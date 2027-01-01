"""mcparr: a small MCP server for a home media stack (Sonarr, Radarr, Lidarr, Jackett, Plex, Deluge).

Runs over stdio as a child of the MCP client; no network port.
Addresses, keys and everything that differs between setups come from an env file (ARR_ENV, default arr.env beside
this file); arr.env.example lists them all. Keys are scrubbed from every result.

Rules built in:
- Reads are free. Anything that deletes, blocklists or calls a non-GET on the raw `api` tool needs
  confirm=True.
- The seeding rule: a torrent from a tracker in SEED_TRACKERS, or any private one, is not removed before SEED_MIN_DAYS of seeding
  time; one that has uploaded (0.01 GB or more, once rounded) also stays until it has gone SEED_IDLE_DAYS without uploading. `call` checks Deluge before every
  queue removal and refuses; there is no override.
- "database is locked" answers are retried.
"""
from __future__ import annotations

import base64
import calendar
import functools
import itertools
import zipfile
import io
import random
import gzip
import http.cookiejar
import json
import os
import re
import sys
import sqlite3
import subprocess
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

import picks

HERE = os.path.dirname(os.path.realpath(__file__))
ENV_FILE = os.environ.get('ARR_ENV') or os.path.join(HERE, 'arr.env')
if not os.path.exists(ENV_FILE):
    sys.exit('no settings file at %s: copy arr.env.example there and fill it in, or point ARR_ENV at yours' % ENV_FILE)
env: dict[str, str] = {}
for line in open(ENV_FILE):
    line = line.strip()
    if '=' in line and not line.startswith('#'):
        k, v = line.split('=', 1)
        env[k.strip()] = v.strip().strip('"\'')


def service(name: str, suffix: str = '') -> tuple[str, str] | None:
    """(address, key) of a service, or None if it is not set up."""
    url, key = env.get(name + '_URL', ''), env.get(name + '_API_KEY', '')
    if bool(url) != bool(key):
        sys.exit('%s: %s_%s is missing; set both %s_URL and %s_API_KEY, or neither' % (ENV_FILE, name, 'API_KEY' if url else 'URL', name, name))
    return (url.rstrip('/') + suffix, key) if url else None


def need(pair: tuple[str, str] | None, name: str) -> tuple[str, str]:
    if not pair:
        raise RuntimeError('%s is not set up: put %s_URL and %s_API_KEY in the settings file' % (name.title(), name, name))
    return pair


def folder_of(name: str, default: str) -> str:
    return (env.get(name) or default).rstrip('/')


APPS = {a: s for a, s in (('sonarr', service('SONARR', '/api/v3')), ('radarr', service('RADARR', '/api/v3')), ('lidarr', service('LIDARR', '/api/v1'))) if s}
JACKETT, PLEX, DELUGE = service('JACKETT'), service('PLEX'), service('DELUGE', '/json')
# Each app's library folder, and the same folder as Plex sees it
ROOTS = {a: folder_of(a.upper() + '_DIR', '/data') + '/' for a in ('radarr', 'sonarr', 'lidarr')}
PLEX_ROOTS = {a: folder_of('PLEX_%s_DIR' % a.upper(), ROOTS[a]) + '/' for a in ROOTS}
DOWNLOADS, FINISHED = folder_of('DOWNLOADS_DIR', '/downloads'), folder_of('FINISHED_DIR', '/finished')
VIDEO_PROFILE, MUSIC_PROFILE = env.get('VIDEO_PROFILE') or 'HD-1080p', env.get('MUSIC_METADATA_PROFILE') or 'Standard'
SECRETS = [v for k, v in env.items() if ('KEY' in k or 'TOKEN' in k) and len(v) >= 8]
squeeze = lambda x: re.sub(r'[^a-z0-9.]', '', x.lower())
SEED_TRACKERS = [x for x in map(squeeze, env.get('SEED_TRACKERS', '').split(',')) if x]   # parts of tracker addresses or indexer names
SEED_MIN = float(env.get('SEED_MIN_DAYS') or 10) * 86400    # seconds of seeding time, not age
SEED_IDLE = float(env.get('SEED_IDLE_DAYS') or 10) * 86400  # and for one that has uploaded: this long since its last upload
# Optional extras that live outside this folder; without them their tools are not offered
AUTOIMPORT, POSTERS, REQUESTS_DB = (os.path.expanduser(env.get(x, '')) for x in ('LIDARR_AUTOIMPORT', 'POSTERS_DIR', 'REQUESTS_DB'))

mcp = MCPServer(
    'arr',
    instructions=(
        'Home media stack: Sonarr (TV), Radarr (movies), Lidarr (music), Jackett (indexers), Plex. '
        'Start with `status`. Look at `plex_item` (or `show_files` for a show) before describing what the user has, and `library_check` before recommending. For something the user cannot find, `why_not_in_plex`. Ask the user before grabbing, removing, blocklisting, deleting or changing '
        'profiles unless they asked for it. '
        + ('Lidarr downloads stuck on unparseable (Japanese) names: use `lidarr_autoimport` (plan first, then apply), not hand imports. ' if AUTOIMPORT else '')
        + 'HARD RULE: torrents from private trackers%s must reach %g days of seeding time before removing them can even be considered, and any that have '
        'uploaded (0.01 GB or more) are left alone to build ratio until they also go %g days without uploading; check with `deluge`. ' % (
            ' (always: %s)' % ', '.join(SEED_TRACKERS) if SEED_TRACKERS else '', SEED_MIN / 86400, SEED_IDLE / 86400)
        + env.get('NOTES', '')
    ),
)


# ---------------------------------------------------------------- helpers
def scrub(s: str) -> str:
    for sec in SECRETS:
        s = s.replace(sec, '***')
    s = re.sub(r'(?i)(\\?"[a-z.]*(?:password|passwd|apikey|api_key|token|secret)\\?"\s*:\s*\\?")[^"\\]+', r'\1***', s)
    return re.sub(r'(?i)(apikey|api_key|x-plex-token|token)=([^&\s"]+)', r'\1=***', s)


def out(obj: Any, limit: int = 60000) -> str:
    s = obj if isinstance(obj, str) else json.dumps(obj, ensure_ascii=False, separators=(',', ':'), default=str)
    s = scrub(s)
    return s if len(s) <= limit else s[:limit] + '\n…(truncated; narrow the request)'


CHANGES = os.path.join(HERE, 'changes.log')  # one JSON line per tool call that changed something
DOING = threading.local()


def log_change(entry: dict) -> None:
    try:
        with open(CHANGES, 'a') as f:
            f.write(scrub(json.dumps({'at': time.strftime('%Y-%m-%d %H:%M:%S'), **entry}, ensure_ascii=False, default=str)) + '\n')
    except OSError:
        pass  # a full disk must not stop the change itself from being reported


def changed(what: str) -> None:
    """Note a change for the log: with the running tool's entry, or on its own when a script or the background made it."""
    if getattr(DOING, 'writes', None) is None:
        log_change({'tool': 'script or background', 'sent': [what]})
    else:
        DOING.writes.append(what)


def tool(when: Any = True) -> Any:
    """mcp.tool(), but only when what it needs is there, and failures keep their message: the library shows only 'Error executing tool' for anything that is not a ToolError."""
    def register(fn: Any) -> Any:
        @functools.wraps(fn)
        def run(*a: Any, **k: Any) -> Any:
            DOING.writes = []
            result = ''
            try:
                result = fn(*a, **k)
                return result
            except Exception as e:
                result = 'FAILED %s: %s' % (type(e).__name__, e)
                raise ToolError(scrub('%s: %s' % (type(e).__name__, e))[:1500]) from e
            finally:
                done, DOING.writes = DOING.writes, None
                if done:
                    log_change({'tool': fn.__name__, 'asked': k or list(a), 'sent': done[:20] + (['and %d more' % (len(done) - 20)] if len(done) > 20 else []), 'result': str(result)[:400]})
        if when:
            mcp.tool(structured_output=False)(run)  # plain text: the structured form sends every quote escaped
        return fn
    return register


TORRENT_KEYS = ['name', 'state', 'progress', 'trackers', 'private', 'seeding_time', 'total_uploaded', 'time_added', 'ratio', 'save_path',
                'total_size', 'num_seeds', 'total_seeds', 'num_peers', 'distributed_copies', 'download_payload_rate',
                'tracker_status', 'message', 'eta', 'stop_at_ratio', 'stop_ratio', 'remove_at_ratio', 'time_since_upload']


def deluge_rpc(*calls: tuple) -> list:
    """Log in to Deluge's web API and run [(method, *params), ...]."""
    url, password = need(DELUGE, 'DELUGE')
    op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def one(method: str, *params: Any) -> Any:
        req = urllib.request.Request(url, data=json.dumps({'method': method, 'params': params, 'id': 1}).encode(),
                                     headers={'Content-Type': 'application/json'})
        with op.open(req, timeout=60) as f:
            raw = f.read()
        d = json.loads(gzip.decompress(raw) if raw[:2] == b'\x1f\x8b' else raw)
        if d.get('error'):
            raise RuntimeError(scrub('deluge %s: %s' % (method, d['error'])))
        return d['result']

    for c in calls:
        if not re.search(r'\.(get|is|list)', c[0], re.I) and c[0] != 'system.listMethods':
            changed('deluge %s %s' % (c[0], json.dumps(c[1:], default=str)[:200]))
    if not one('auth.login', password):
        raise RuntimeError('Deluge refused the login')
    if not one('web.connected'):
        raise RuntimeError('the Deluge web UI is not connected to its daemon')
    return [one(*c) for c in calls]


def strict(*names: str) -> bool:
    """Whether any of these tracker addresses or indexer names is one listed in SEED_TRACKERS."""
    return any(x in squeeze(n) for n in names for x in SEED_TRACKERS)


def seed_protection(t: dict, indexer: str = '') -> str:
    """Why this torrent must not be removed yet, or '' if the seeding rule does not stop it."""
    urls = [x.get('url', '') for x in t.get('trackers') or []]
    listed = strict(*urls, indexer)
    if not listed and urls and not t.get('private'):
        return ''
    up, seeded, idle = t.get('total_uploaded'), t.get('seeding_time'), t.get('time_since_upload')
    num = lambda v: isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0
    if not num(up) or round(up / 1e9, 2) > 0:   # a few MB, shown as 0.0 GB, counts as no upload
        # uploaded: kept to build ratio, until it has seeded long enough AND gone long enough without uploading anything
        if num(up) and num(seeded) and seeded >= SEED_MIN and num(idle) and idle >= SEED_IDLE:
            return ''
        return 'strict or private tracker: uploaded %s GB, last %s, so it is left alone to build ratio' % (
            round(up / 1e9, 2) if num(up) else 'unknown', '%.1f days ago' % (idle / 86400) if num(idle) else 'unknown')
    if num(seeded) and seeded >= SEED_MIN:
        return ''
    days = '%.1f' % (seeded / 86400) if isinstance(seeded, (int, float)) else 'unknown'
    return '%s: seeded %s of the required %g days' % (
        'tracker with a seeding rule' if listed else 'private or unidentified tracker', days, SEED_MIN / 86400)


def leaves_torrent(path: str) -> bool:
    """A single queue removal that only makes the app forget the download: Deluge is not touched. Anything unclear counts as a removal."""
    p, _, query = path.partition('?')
    q = sorted((k.lower(), v.lower()) for k, v in urllib.parse.parse_qsl(query, keep_blank_values=True))
    return bool(re.fullmatch(r'/queue/\d+', p)) and q == [('blocklist', 'false'), ('removefromclient', 'false')]


def guard_removal(app: str, method: str, path: str, data: Any) -> None:
    """Refuse anything that makes an app remove a protected torrent. Fails closed."""
    p = path.split('?')[0].strip('/').lower()
    mode = [str(v).lower() for k, v in data.items() if k.lower() == 'importmode'] if isinstance(data, dict) else []
    if method == 'POST' and p == 'command' and isinstance(data, dict):
        name = str(data.get('name') or '').lower()
        # 'auto' (also what a missing importMode means) moves files; fine only for files already in the library, never for downloads
        inside = lambda p: p.startswith(ROOTS[app]) and '..' not in p.split('/') and not any((p.lower() + '/').startswith(x.lower() + '/') for x in (DOWNLOADS, FINISHED))
        in_downloads = name != 'manualimport' or not all(isinstance(f, dict) and inside(str(f.get('path') or '')) for f in data.get('files') or [{}])
        if set(mode) - {'copy', 'auto'} or (name == 'manualimport' or name.startswith('downloaded')) and mode != ['copy'] and in_downloads:
            raise RuntimeError("REFUSED: an import that is not importMode 'copy' takes the files away from a torrent that is still seeding")
    if method == 'DELETE' and leaves_torrent(path):
        return
    if method == 'DELETE' and p.split('/')[0] == 'queue':
        ids = set((data or {}).get('ids') or []) if p == 'queue/bulk' else {int(p.split('/')[1])}
        recs = queue_of(app)
        items = [x for x in recs if x['id'] in ids]
        if not ids or len(items) != len(ids):
            raise RuntimeError('REFUSED: cannot match every queue id to a torrent, so the seeding rule cannot be checked')
        hashes = {(x.get('downloadId') or '').lower(): x.get('indexer') or '' for x in items}
    elif method == 'POST' and p.startswith('history/failed'):
        h = p.split('/')[-1]
        recs = call(app, '/history?pageSize=1000&sortKey=date&sortDirection=descending')['records']
        hit = [x for x in recs if str(x['id']) == h]
        if not hit:
            raise RuntimeError('REFUSED: history item not found, so the seeding rule cannot be checked')
        hashes = {(hit[0].get('downloadId') or '').lower(): (hit[0].get('data') or {}).get('indexer') or ''}
    else:
        return
    torrents = deluge_rpc(('core.get_torrents_status', {}, TORRENT_KEYS))[0]
    for h, indexer in hashes.items():
        if h not in torrents:
            if h:
                continue  # already gone from Deluge: nothing left to stop seeding
            raise RuntimeError('REFUSED: no torrent hash, so the seeding rule cannot be checked')
        why = seed_protection(torrents[h], indexer)
        if why:
            raise RuntimeError('REFUSED, hard rule: %s (%s). Do not look for another way to remove it.' % (torrents[h]['name'], why))


def call(app: str, path: str, data: Any = None, method: str | None = None, timeout: int = 180) -> Any:
    if app not in ROOTS:
        raise ValueError('app must be one of sonarr, radarr, lidarr')
    need(APPS.get(app), app.upper())
    base, key = APPS[app]
    method = (method or ('POST' if data is not None else 'GET')).upper()
    way = path.split('?')[0]
    if not way.startswith('/') or '%' in way or '//' in way or '\\' in way or any(seg in ('.', '..') for seg in way.split('/')):
        raise ValueError('path must be a plain one like /queue/12 (no %, //, . or .. before the ?)')  # the guard below reads it as text
    guard_removal(app, method, path, data)
    body = json.dumps(data).encode() if data is not None else None
    if method != 'GET':
        changed('%s %s %s %s' % (app, method, path, (body or b'').decode()[:200]))
    for attempt in range(5):
        req = urllib.request.Request(base + path, data=body, method=method,
                                     headers={'X-Api-Key': key, 'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as f:
                raw = f.read()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as e:
            text = e.read().decode(errors='replace')
            if 'database is locked' in text and attempt < 4:
                time.sleep(4 + attempt * 3)
                continue
            raise RuntimeError(scrub('%s %s %s -> HTTP %d: %s' % (app, method, path.split('?')[0], e.code, text[:600])))


def plex(path: str, method: str = 'GET') -> Any:
    base, tok = need(PLEX, 'PLEX')
    if method != 'GET':
        changed('plex %s %s' % (method, path[:200]))
    req = urllib.request.Request(base + path, method=method, headers={'X-Plex-Token': tok, 'Accept': 'application/json'})
    with urllib.request.urlopen(req, timeout=60) as f:
        raw = f.read()
        return json.loads(raw).get('MediaContainer') if raw else None


UNMATCHED = {'sonarr': '&includeUnknownSeriesItems=true', 'radarr': '&includeUnknownMovieItems=true', 'lidarr': '&includeUnknownArtistItems=true'}


def queue_of(app: str, extra: str = '') -> list[dict]:
    """An app's whole queue, with the downloads it could not match to anything in the library."""
    return call(app, '/queue?pageSize=1000' + UNMATCHED[app] + extra)['records']


def pct(q: dict) -> int:
    return int(100 * (1 - q['sizeleft'] / q['size'])) if q.get('size') else 0


def qmsgs(q: dict) -> str:
    return ' | '.join(m for s in q.get('statusMessages') or [] for m in s.get('messages') or [])


def apps_of(app: str) -> list[str]:
    return list(APPS) if app in ('all', '', None) else [app]


# ---------------------------------------------------------------- read tools
@tool()
def status() -> str:
    """Overview of Sonarr, Radarr and Lidarr: version, uptime, health warnings, queue size and problems,
    missing counts, free space, and anything that could stop a protected torrent from seeding."""
    res: dict[str, Any] = {}
    for app in APPS:
        try:
            s = call(app, '/system/status')
            health = [h['source'] + ': ' + h['message'][:120] for h in call(app, '/health') if h['source'] != 'AllowedHostsCheck']
            q = queue_of(app)
            prob = [{'id': x['id'], 'title': x['title'][:80], 'state': x.get('trackedDownloadState'), 'msg': qmsgs(x)[:120]}
                    for x in q if x.get('trackedDownloadStatus') != 'ok']
            if app == 'radarr':
                miss = sum(1 for m in call(app, '/movie') if m['monitored'] and not m.get('hasFile'))
            else:
                miss = call(app, '/wanted/missing?pageSize=1&monitored=true')['totalRecords']
            res[app] = {'version': s['version'], 'started': s['startTime'][:16], 'health': health or 'ok',
                        'queue': len(q), 'queue_problems': prob, 'missing_monitored': miss}
        except Exception as e:  # noqa: BLE001
            res[app] = {'error': str(e)[:300]}
    try:
        d = max((x for x in call('radarr', '/diskspace') if ROOTS['radarr'].startswith(x['path'].rstrip('/') + '/')), key=lambda x: len(x['path']))
        res['data_free_tb'] = round(d['freeSpace'] / 1e12, 2)
    except Exception:  # noqa: BLE001
        pass
    try:
        res['seeding_risks'] = seeding_risks() or 'none: nothing would stop a protected torrent early'
    except Exception as e:  # noqa: BLE001
        res['seeding_risks'] = 'NOT CHECKED: ' + scrub(str(e))[:200]
    return out(res)


def ratio_stop(t: dict) -> bool:
    """Deluge will stop or remove it at a ratio it could reach. A ratio of 100 or more counts as never."""
    r = t.get('stop_ratio')
    return bool(t.get('stop_at_ratio') or t.get('remove_at_ratio')) and not (isinstance(r, (int, float)) and r >= 100)


def seeding_risks() -> list[str]:
    """What could stop or remove a protected torrent without anyone asking: Deluge's ratio stops and the apps' seed goals."""
    cfg, ts = deluge_rpc(('core.get_config_values', ['stop_seed_at_ratio', 'stop_seed_ratio']), ('core.get_torrents_status', {}, TORRENT_KEYS))
    risks = []
    for t in ts.values():
        if seed_protection(t):
            if ratio_stop(t):
                risks.append('%s: set to stop or be removed at ratio %s' % (t['name'], t.get('stop_ratio')))
            if t['progress'] >= 100 and t['state'] in ('Paused', 'Error'):
                risks.append('%s: finished but %s, so not seeding' % (t['name'], t['state'].lower()))
    for a in APPS:
        for i in call(a, '/indexer'):
            if not strict(i['name']):
                continue
            goal = {f['name']: f.get('value') for f in i['fields']}
            ratio = goal.get('seedCriteria.seedRatio')
            if ratio is None and cfg['stop_seed_at_ratio'] or ratio is not None and ratio < 100:
                risks.append('%s: new %s downloads would stop at ratio %s' % (a, i['name'], cfg['stop_seed_ratio'] if ratio is None else ratio))
            for k, v in goal.items():
                if 'seedtime' in k.lower() and v and v * 60 < SEED_MIN:
                    risks.append('%s: new %s downloads would stop after %s minutes' % (a, i['name'], v))
    return risks


@tool()
def queue(app: str = 'all', problems_only: bool = False) -> str:
    """Download queue, one entry per download. app: sonarr, radarr, lidarr or all. Each: id (for queue_remove), title, size, percent done,
    state, messages, hash (downloadId), and the movie, series or album id. A season pack says how many episodes it covers. path: once it is finished."""
    res = {}
    for a in apps_of(app):
        groups: dict[str, list[dict]] = {}
        for x in queue_of(a):
            groups.setdefault(x.get('downloadId') or 'queue %d' % x['id'], []).append(x)
        items = []
        for rows in groups.values():
            x = next((y for y in rows if y.get('trackedDownloadStatus') != 'ok'), rows[0])  # the one with trouble speaks for the download
            if problems_only and x.get('trackedDownloadStatus') == 'ok':
                continue
            many = ({'episodes': len(rows)} if a == 'sonarr' else {'albumIds': sorted({y['albumId'] for y in rows if y.get('albumId')})}) if len(rows) > 1 else {'episodeId': x.get('episodeId'), 'albumId': x.get('albumId')}
            e = {'id': x['id'], 'title': x['title'][:90], 'gb': round(x['size'] / 1e9, 2), 'pct': pct(x), 'state': x.get('trackedDownloadState'),
                 'status': x.get('trackedDownloadStatus'), 'timeleft': x.get('timeleft'), 'msg': ' | '.join(dict.fromkeys(m for m in (qmsgs(y) for y in rows) if m))[:300],
                 'path': x.get('outputPath') if pct(x) == 100 else None, 'indexer': x.get('indexer'), 'added': (x.get('added') or '')[:16],
                 'movieId': x.get('movieId'), 'seriesId': x.get('seriesId'), **many, 'downloadId': x.get('downloadId')}
            items.append({k: v for k, v in e.items() if v not in (None, '')})
        res[a] = items
    return out(res)


@tool()
def missing(app: str, limit: int = 100) -> str:
    """Monitored items without files. sonarr: episodes grouped by series; radarr: movies; lidarr: albums
    grouped by artist."""
    if app == 'radarr':
        ms = [m for m in call('radarr', '/movie') if m['monitored'] and not m.get('hasFile')]
        return out([{'id': m['id'], 'title': m['title'], 'year': m['year'], 'available': m.get('isAvailable'),
                     'profileId': m['qualityProfileId']} for m in ms][:limit])
    recs, page = [], 1
    inc = 'includeSeries=true' if app == 'sonarr' else 'includeArtist=true'
    while True:
        d = call(app, '/wanted/missing?pageSize=500&page=%d&monitored=true&%s' % (page, inc))
        recs += d['records']
        if len(recs) >= d['totalRecords'] or not d['records']:
            break
        page += 1
    groups: dict[str, list] = {}
    for r in recs:
        if app == 'sonarr':
            groups.setdefault(r['series']['title'], []).append('S%02dE%02d %s (%s) id%d' % (
                r['seasonNumber'], r['episodeNumber'], (r.get('title') or '')[:40], (r.get('airDateUtc') or '')[:10], r['id']))
        else:
            groups.setdefault(r['artist']['artistName'], []).append('%s [%s %s] id%d' % (
                r['title'][:50], r.get('albumType'), (r.get('releaseDate') or '')[:10], r['id']))
    ordered = dict(sorted(groups.items(), key=lambda kv: -len(kv[1])))
    return out({'total': len(recs), 'by_' + ('series' if app == 'sonarr' else 'artist'):
                {k: v[:limit] for k, v in list(ordered.items())[:limit]}})


@tool()
def find(app: str, term: str) -> str:
    """Find titles already in the library by name (part of the name; case and accents ignored). Returns ids, profile,
    monitored, file state, path."""
    if app == 'radarr':
        items = [m for m in call('radarr', '/movie') if named(term, m['title']) or named(term, m.get('originalTitle') or '')]
        return out([{'id': m['id'], 'title': m['title'], 'year': m['year'], 'tmdbId': m['tmdbId'], 'profileId': m['qualityProfileId'],
                     'monitored': m['monitored'], 'hasFile': m.get('hasFile'), 'gb': round(m.get('sizeOnDisk', 0) / 1e9, 1),
                     'quality': (m.get('movieFile') or {}).get('quality', {}).get('quality', {}).get('name'),
                     'originalLanguage': (m.get('originalLanguage') or {}).get('name'), 'path': m.get('path')} for m in items])
    if app == 'sonarr':
        items = [s for s in call('sonarr', '/series') if named(term, s['title'])]
        return out([{'id': s['id'], 'title': s['title'], 'year': s['year'], 'tvdbId': s.get('tvdbId'), 'profileId': s['qualityProfileId'],
                     'monitored': s['monitored'], 'type': s.get('seriesType'), 'path': s.get('path'),
                     'seasons': [{'n': x['seasonNumber'], 'mon': x['monitored'], 'files': x['statistics']['episodeFileCount'],
                                  'eps': x['statistics']['totalEpisodeCount']} for x in s['seasons']]} for s in items])
    if app == 'lidarr':
        arts = [a for a in call('lidarr', '/artist') if named(term, a['artistName'])]
        res = []
        for a in arts:
            albums = call('lidarr', '/album?artistId=%d' % a['id'])
            res.append({'id': a['id'], 'artist': a['artistName'], 'monitored': a['monitored'], 'path': a['path'],
                        'metadataProfileId': a['metadataProfileId'], 'monitorNewItems': a.get('monitorNewItems'),
                        'albums': sorted([{'id': b['id'], 'title': b['title'], 'type': b.get('albumType'),
                                           'date': (b.get('releaseDate') or '')[:10], 'mon': b['monitored'],
                                           'files': (b.get('statistics') or {}).get('trackFileCount', 0),
                                           'tracks': (b.get('statistics') or {}).get('trackCount', 0)} for b in albums],
                                         key=lambda x: x['date'], reverse=True)})
        return out(res)
    raise ValueError('app must be sonarr, radarr or lidarr')


FOUND: dict[str, dict] = {}  # short release number -> the release, for grab
MARK = ''.join(random.choice('bcdfghjkmnpqrstvwxz') for _ in range(3))  # new at every start, so an old number never means another release
COUNT = itertools.count(1)
OTHER_TITLE = re.compile(r'^(Unknown (Series|Movie)|Wrong (series|movie))', re.I)


@tool()
def releases(app: str, item_id: int, top: int = 15, include_rejected: bool = True, season: int = 0, other_titles: bool = False) -> str:
    """Interactive search for one item: radarr movie id, sonarr episode id, or lidarr album id
    (or sonarr series id with season, for season packs). Returns releases sorted by seeders with `release` (the number to give
    `grab`), size, quality, custom format score, languages and rejection reasons. Results Sonarr or Radarr reads as another title are left out and
    counted; other_titles=True shows them, for a release it misreads. Can take a minute or two."""
    if season and app != 'sonarr':
        return 'season is for sonarr only, with item_id = the series id'
    param = {'radarr': 'movieId', 'sonarr': 'episodeId', 'lidarr': 'albumId'}[app]
    rel = call(app, '/release?seriesId=%d&seasonNumber=%d' % (item_id, season) if season else '/release?%s=%d' % (param, item_id), timeout=400)
    rows, hidden = [], 0
    for r in sorted(rel, key=lambda r: -(r.get('seeders') or 0)):
        if r.get('rejected') and not include_rejected:
            continue
        if app != 'lidarr' and not other_titles and any(OTHER_TITLE.match(x) for x in r.get('rejections') or []):
            hidden += 1
            continue
        if len(rows) >= top:
            break
        n = '%s%d' % (MARK, next(COUNT))
        FOUND[n] = {'app': app, 'guid': r['guid'], 'indexerId': r['indexerId'], 'title': r['title'], 'quality': r.get('quality'),
                    'languages': [l for l in r.get('languages') or [] if l.get('name') != 'Unknown']}
        rows.append({'release': n, 'title': r['title'][:140], 'mb': round(r['size'] / 1e6), 'seeders': r.get('seeders'),
                     'quality': r['quality']['quality']['name'], 'cf': r.get('customFormatScore'), **({'pack': r.get('fullSeason')} if app == 'sonarr' else {}),
                     'langs': [l['name'] for l in r.get('languages') or []], 'indexer': r.get('indexer'),
                     'rejections': [x[:120] for x in r.get('rejections') or []]})
    hidden = hidden if len(rows) < top else sum(1 for r in rel if app != 'lidarr' and not other_titles and any(OTHER_TITLE.match(x) for x in r.get('rejections') or []))
    return out({'count': len(rel), **({'read_as_other_titles': '%d left out; other_titles=True shows them' % hidden} if hidden else {}), 'releases': rows})


def jackett_rows(query: str, indexer: str = 'all', category: str = '') -> list[dict]:
    """Jackett's results, best seeded first; `link` (a magnet, or Jackett's own address, which holds its key) is never to be shown."""
    base, key = need(JACKETT, 'JACKETT')
    params = {'apikey': key, 't': 'search', 'q': query}
    if category:
        params['cat'] = category
    url = '%s/api/v2.0/indexers/%s/results/torznab/api?%s' % (base, indexer, urllib.parse.urlencode(params))
    root = ET.fromstring(urllib.request.urlopen(url, timeout=120).read())
    if root.tag == 'error':
        raise RuntimeError('Jackett: ' + root.get('description', '')[:300])
    ns = '{http://torznab.com/schemas/2015/feed}'
    rows = []
    for it in root.findall('.//item'):
        attrs = {a.get('name'): a.get('value') for a in it.findall(ns + 'attr')}
        rows.append({'title': it.findtext('title'), 'mb': round(int(it.findtext('size') or 0) / 1e6),
                     'seeders': int(attrs.get('seeders') or 0), 'indexer': it.findtext('jackettindexer'),
                     'date': (it.findtext('pubDate') or '')[:16],
                     'link': attrs.get('magneturl') or it.findtext('link') or ''})
    return sorted(rows, key=lambda r: -r['seeders'])


@tool()
def jackett_search(query: str, indexer: str = 'all', category: str = '', top: int = 20) -> str:
    """Search Jackett directly (all indexers, or the id of one of them). category: torznab ids like 2000 movies, 5000 TV, 3000 audio. Only for finding what
    exists; grab through `releases` + `grab` so the app tracks the download."""
    rows = [{k: v for k, v in r.items() if k != 'link'} for r in jackett_rows(query, indexer, category)]
    return out({'count': len(rows), 'results': rows[:top]})


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a: Any, **k: Any) -> None:
        return None


@tool()
def jackett_grab(query: str, title: str, confirm: bool = False) -> str:
    """Download a release only `jackett_search` finds (the app's own `releases` does not list it): the same query, and the release's full
    title. Goes straight to Deluge, so no app tracks it: when finished use `import_movie` or `import_pack`. Refuses trackers under the
    seeding rule (grab those through the app). Without confirm: what it would add. Only what the user asked for or approved."""
    hits = [r for r in jackett_rows(query) if r['title'] == title and r['link']]
    if not hits:
        return 'no result with exactly that title'
    ok = [r for r in hits if not strict(r['indexer'] or '')]
    if not ok:
        return 'refused: that is from a tracker under the seeding rule; use `releases` and `grab`'
    r = ok[0]
    show = {k: v for k, v in r.items() if k != 'link'}
    if not confirm:
        return out({'would_add': show, 'note': 'nothing done; call again with confirm=True'})
    link, blob = r['link'], b''
    if not link.startswith('magnet:'):
        try:
            blob = urllib.request.build_opener(NoRedirect).open(link, timeout=90).read()
        except urllib.error.HTTPError as e:   # Jackett answers some with a redirect to the magnet
            link = e.headers.get('Location') or ''
            if e.code not in (301, 302, 303, 307, 308) or not link.startswith('magnet:'):
                raise RuntimeError('Jackett did not give the torrent (HTTP %d)' % e.code) from None
    if blob and not blob.startswith(b'd'):
        raise RuntimeError('what Jackett gave is not a torrent file')
    h = deluge_rpc(('core.add_torrent_file', 'release.torrent', base64.b64encode(blob).decode(), {}) if blob else ('core.add_torrent_magnet', link, {}))[0]
    return out({'added': show, 'hash': h, 'note': 'follow with `deluge`; import it when finished'})


@tool()
def history(app: str, limit: int = 30, event: str = '', item_id: int = 0) -> str:
    """Recent history. event: grabbed, imported (downloadFolderImported / trackFileImported),
    failed, deleted, or empty for all. item_id: movie / series / album id to filter."""
    if item_id and app != 'lidarr':
        rec = call(app, '/history/movie?movieId=%d' % item_id if app == 'radarr' else '/history/series?seriesId=%d' % item_id)
        rec.sort(key=lambda h: h['date'], reverse=True)
    else:
        rec = call(app, '/history?pageSize=%d&sortKey=date&sortDirection=descending%s' % (
            1000 if event or item_id else max(limit, 50), '&albumId=%d' % item_id if item_id else ''))['records']
    key = {'radarr': 'movieId', 'sonarr': 'seriesId', 'lidarr': 'albumId'}[app]
    rows = []
    for h in rec:
        if item_id and h.get(key) != item_id:
            continue
        if event and event.lower() not in h['eventType'].lower():
            continue
        d = h.get('data') or {}
        rows.append({'date': h['date'][:16], 'event': h['eventType'], 'title': h['sourceTitle'][:100], key: h.get(key),
                     'indexer': d.get('indexer'), 'message': d.get('message') or d.get('reason'),
                     'imported': d.get('importedPath'), 'downloadId': h.get('downloadId')})
    return out(rows[:limit])


def plex_people() -> dict:
    """Account id -> name, as Plex's server knows them."""
    return {a.get('id'): a.get('name') or 'account %s' % a.get('id') for a in plex('/accounts').get('Account', [])}


def plex_title(x: dict) -> str:
    return (x.get('grandparentTitle') + ' - ' if x.get('grandparentTitle') else '') + x.get('title', '')


@tool()
def plex_now() -> str:
    """Who is using Plex right now: person, title, how far in, playing or paused, player, at home or away, and whether
    the video is sent as is or converted. Read only."""
    rows = []
    for x in plex('/status/sessions').get('Metadata', []):
        pl, tr = x.get('Player') or {}, x.get('TranscodeSession')
        rows.append({'who': (x.get('User') or {}).get('title'), 'title': plex_title(x), 'type': x.get('type'), 'state': pl.get('state'),
                     'minute': '%d of %d' % (x.get('viewOffset', 0) // 60000, x.get('duration', 0) // 60000),
                     'player': ' / '.join(v for v in (pl.get('product'), pl.get('title')) if v), 'home': pl.get('local'),
                     'video': 'as is' if not tr else 'converted' if tr.get('videoDecision') == 'transcode' else 'as is, repackaged'})
    return out(rows or 'nobody is playing anything')


@tool()
def plex_history(limit: int = 30) -> str:
    """What was watched or played recently in Plex (newest first)."""
    import datetime
    rows, who = [], plex_people()
    for h in plex('/status/sessions/history/all?sort=viewedAt:desc&X-Plex-Container-Start=0&X-Plex-Container-Size=%d' % limit).get('Metadata', []):
        rows.append({'when': datetime.datetime.fromtimestamp(h['viewedAt']).isoformat()[:16], 'type': h.get('type'),
                     'title': plex_title(h), 'who': who.get(h.get('accountID'), h.get('accountID'))})
    return out(rows)


@tool()
def plex_recent(kind: str = 'music', limit: int = 15) -> str:
    """Most recently added items in a Plex library. kind: movies, tv or music."""
    import datetime
    t = {'movies': 'movie', 'tv': 'show', 'music': 'artist'}[kind]
    sec = [s for s in plex('/library/sections')['Directory'] if s['type'] == t][0]
    typ = {'movie': 1, 'show': 4, 'artist': 9}[t]
    rows = [{'added': datetime.datetime.fromtimestamp(x['addedAt']).isoformat()[:16],
             'title': (x.get('grandparentTitle') or x.get('parentTitle') or '') + ' - ' + x['title']}
            for x in plex('/library/sections/%s/all?type=%d&sort=addedAt:desc&X-Plex-Container-Size=%d' % (sec['key'], typ, limit)).get('Metadata', [])]
    return out({'library': sec['title'], 'scanned_at': sec.get('scannedAt'), 'items': rows})


# ---------------------------------------------------------------- write tools
@tool()
def grab(app: str, guid: str = '', indexer_id: int = 0, override_id: int = 0, override_parent_id: int = 0, override_season: int = 0, release: str = '') -> str:
    """Send one release to Deluge through the app: release = its number from `releases` (or guid and indexer_id, if known another way).
    For releases the app cannot parse (e.g. Japanese names), set override_id to the album (lidarr),
    movie (radarr) or episode (sonarr) id, and override_parent_id to the artist (lidarr) or series
    (sonarr) id. A whole season Sonarr cannot parse: override_parent_id = series id and override_season = the season; it looks the
    release up again first (up to a few minutes), and the finished download may then need `import_pack`. Only grab what the user asked for or approved."""
    name = ''
    if release:
        hit = FOUND.get(release.strip().lower())
        if guid or not hit or hit['app'] != app:
            return 'not grabbed: %s' % ('give release or guid, not both' if guid else 'no such release number; search again with `releases`' if not hit else 'that release is from %s' % hit['app'])
        guid, indexer_id, name = hit['guid'], hit['indexerId'], hit['title'] + ': '
    if not guid or not indexer_id:
        return 'not grabbed: give release, or guid and indexer_id'
    if override_season:
        if app != 'sonarr' or not override_parent_id or override_id:
            return 'override_season is for sonarr, with override_parent_id = the series id and no override_id'
        eps = [e['id'] for e in call('sonarr', '/episode?seriesId=%d' % override_parent_id) if e['seasonNumber'] == override_season]
        rel = [r for r in call('sonarr', '/release?seriesId=%d&seasonNumber=%d' % (override_parent_id, override_season), timeout=400) if r['guid'] == guid]
        if not eps or not rel:
            return 'not grabbed: %s' % ('Sonarr has no such season' if not eps else 'the release is no longer in the search results')
        langs = [x for x in rel[0].get('languages') or [] if x.get('name') != 'Unknown'] or [call('sonarr', '/series/%d' % override_parent_id)['originalLanguage']]
        call('sonarr', '/release', {'guid': guid, 'indexerId': indexer_id, 'shouldOverride': True, 'seriesId': override_parent_id, 'episodeIds': eps,
                                    'quality': rel[0]['quality'], 'languages': langs})
        return name + 'grabbed for all %d episodes of season %d; follow it in `queue` or `deluge`, and use `import_pack` if Sonarr does not import it' % (len(eps), override_season)
    body: dict[str, Any] = {'guid': guid, 'indexerId': indexer_id}
    if override_id:
        if app == 'lidarr':
            body.update(albumId=override_id, albumIds=[override_id], artistId=override_parent_id or None)
        elif app == 'radarr':
            body.update(movieId=override_id)
        else:
            body.update(episodeId=override_id, episodeIds=[override_id], seriesId=override_parent_id or None)
        hit = next((x for x in FOUND.values() if x['guid'] == guid and x['app'] == app and x.get('quality')), None)
        if app != 'lidarr' and hit:   # Sonarr and Radarr only take the ids with shouldOverride, which needs quality and languages
            body.update(shouldOverride=True, quality=hit['quality'], languages=hit.get('languages') or [])
    call(app, '/release', body)
    return name + 'grabbed; it should appear in `queue` within a minute'


@tool()
def search(app: str, ids: list[int]) -> str:
    """Ask the app to search automatically for these items (radarr movie ids, sonarr episode ids, lidarr
    album ids) and grab the best match. Never use for bulk 'search all missing': the user does not want that."""
    if len(ids) > 40:
        raise ValueError('more than 40 ids: that is a bulk search; ask the user first and split it')
    name, key = {'radarr': ('MoviesSearch', 'movieIds'), 'sonarr': ('EpisodeSearch', 'episodeIds'),
                 'lidarr': ('AlbumSearch', 'albumIds')}[app]
    c = call(app, '/command', {'name': name, key: ids})
    return 'search %s (command %d)' % (c['status'], c['id'])


def unlabel(app: str, q: dict) -> str:
    """Take the app's label off a torrent, so the app stops tracking it. Refuses if that could change how it seeds."""
    h = (q.get('downloadId') or '').lower()
    t = torrent_data(h)
    if seed_protection(t, q.get('indexer') or ''):
        return 'not cleared: %s cannot drop this entry itself, and the torrent is protected by the seeding rule, so its label is left alone' % app
    label = deluge_rpc(('core.get_torrent_status', h, ['label']))[0].get('label')
    if label:
        opt = deluge_rpc(('label.get_options', label))[0]
        if any(v for k, v in opt.items() if k.startswith('apply_')):
            return 'not cleared: the Deluge label %s carries torrent settings, so removing it could change how it seeds' % label
        deluge_rpc(('label.set_torrent', h, ''))
    for _ in range(15):
        time.sleep(6)
        if all(x['id'] != q['id'] for x in queue_of(app)):
            return 'cleared from the queue by taking the label %s off the torrent, which stays in Deluge' % label
    return 'NOT CONFIRMED: the label %s was taken off the torrent, but %s still lists it' % (label, app)


@tool()
def queue_remove(app: str, queue_id: int, blocklist: bool = False, confirm: bool = False, also_search: bool = False,
                 keep_torrent: bool = False) -> str:
    """Remove a queue item and its data from Deluge. blocklist=True stops that release being grabbed again.
    also_search=True lets the app look for a replacement. keep_torrent=True only clears the entry, for a leftover that was already
    imported: the torrent and its data stay in Deluge and keep seeding. Needs confirm=True."""
    if keep_torrent and (blocklist or also_search):
        return 'keep_torrent only clears the entry; it cannot go with blocklist or also_search'
    if not confirm:
        q = [x for x in queue_of(app) if x['id'] == queue_id]
        if not q:
            return 'no such queue id'
        if keep_torrent:
            return out({'would_clear': q[0]['title'], 'torrent': 'stays in Deluge', 'note': 'call again with confirm=True'})
        try:
            guard_removal(app, 'DELETE', '/queue/%d' % queue_id, None)
        except RuntimeError as e:
            return out({'title': q[0]['title'], 'refused': str(e)})
        return out({'would_remove': q[0]['title'], 'blocklist': blocklist,
                    'note': 'call again with confirm=True'})
    if keep_torrent:
        q = [x for x in queue_of(app) if x['id'] == queue_id]
        if not q:
            return 'no such queue id'
        try:
            call(app, '/queue/%d?removeFromClient=false&blocklist=false' % queue_id, method='DELETE')
        except RuntimeError as e:
            if 'NullReference' not in str(e):
                raise
            return unlabel(app, q[0])  # the app crashes on a download it never matched to a title
        return 'cleared from the queue; the torrent stays in Deluge'
    call(app, '/queue/%d?removeFromClient=true&blocklist=%s&skipRedownload=%s' % (
        queue_id, str(blocklist).lower(), str(not also_search).lower()), method='DELETE')
    return 'removed%s' % (' and blocklisted' if blocklist else '')


@tool()
def deluge(name: str = '', files: bool = False) -> str:
    """Torrents in Deluge: state, percent, peers, tracker message, folder, seeding days, and `protected` when the
    seeding rule forbids removing it. name: optional text to filter by. files=True also lists
    each torrent's files with size and percent (up to 5 torrents). Read only."""
    ts = deluge_rpc(('core.get_torrents_status', {}, TORRENT_KEYS))[0]
    rows = [{
        'hash': h, 'name': t['name'], 'state': t['state'], 'pct': round(t['progress'], 1),
        'gb': round(t['total_size'] / 1e9, 2), 'folder': t['save_path'], 'kb_s': t['download_payload_rate'] // 1024,
        'seeds': '%s (%s total)' % (t['num_seeds'], t['total_seeds']), 'peers': t['num_peers'],
        'copies_available': round(t['distributed_copies'], 2), 'tracker': t['tracker_status'], 'msg': t['message'],
        'ratio': round(t['ratio'], 2), 'uploaded_gb': round(t['total_uploaded'] / 1e9, 2), 'seeded_days': round(t['seeding_time'] / 86400, 2),
        'added': time.strftime('%Y-%m-%d', time.localtime(t['time_added'])) if t.get('time_added') else None,
        'last_upload': ('never' if not t.get('total_uploaded') else '%.1f days ago' % (t['time_since_upload'] / 86400)
                        if isinstance(t.get('time_since_upload'), (int, float)) and t['time_since_upload'] >= 0 else 'unknown'),
        'protected': seed_protection(t) or False, **({'minutes_left': round(t['eta'] / 60)} if t.get('eta') and t['progress'] < 100 else {}),
    } for h, t in ts.items() if named(name, t['name'])]
    if files:
        if len(rows) > 5:
            return '%d torrents match; narrow the name to list files' % len(rows)
        more = deluge_rpc(*[('core.get_torrent_status', x['hash'], ['files', 'file_progress', 'file_priorities']) for x in rows])
        for x, d in zip(rows, more):
            kinds: dict[str, int] = {}
            if len(d['files']) > 60:  # hundreds of subtitles or songs: list the large files, count the rest
                for f in d['files']:
                    if f['size'] < 5e7:
                        k = os.path.splitext(f['path'])[1].lower() or 'no extension'
                        kinds[k] = kinds.get(k, 0) + 1
                x['small_files'] = kinds
            x['files'] = [{'file': f['path'], 'gb': round(f['size'] / 1e9, 2), 'pct': round(100 * g), **({} if w else {'skipped': True})}
                          for f, g, w in zip(d['files'], d['file_progress'], d['file_priorities']) if not kinds or f['size'] >= 5e7]
    return out(rows)


@tool()
def deluge_to_finished(torrent_hash: str) -> str:
    """Move a completed torrent's data from the downloads folder to the finished folder, where the apps can import it."""
    h = torrent_hash.lower()
    t = deluge_rpc(('core.get_torrents_status', {}, TORRENT_KEYS))[0].get(h)
    if not t:
        return 'no such torrent'
    if t['progress'] < 100:
        return 'not moved: only %.1f%% done' % t['progress']
    if t['save_path'].rstrip('/') == FINISHED:
        return 'already in %s' % FINISHED
    deluge_rpc(('core.move_storage', [h], FINISHED))
    return 'moving %s to %s' % (t['name'], FINISHED)


@tool()
def set_series_type(series: list[int], series_type: str) -> str:
    """Sonarr: mark shows as anime, standard or daily. Anime lets Sonarr read fansub names numbered
    'Show - 13' (absolute numbers); file names stay as the naming settings say. series: Sonarr series ids."""
    if series_type not in ('anime', 'standard', 'daily') or not series:
        return 'nothing changed: series_type is anime, standard or daily, with at least one series id'
    res = call('sonarr', '/series/editor', {'seriesIds': series, 'seriesType': series_type}, method='PUT') or []
    return '%s now: %s' % (series_type, ', '.join(r['title'] for r in res if r.get('seriesType') == series_type))


@tool()
def set_monitored(app: str, ids: list[int], monitored: bool, kind: str = '', seasons: list[int] | None = None) -> str:
    """Monitor or unmonitor. radarr: movie ids. sonarr: episode ids (kind='episode', default) or series ids
    (kind='series'), or whole seasons of one show: ids=[series id], seasons=[...]. lidarr: album ids (kind='album', default) or artist ids (kind='artist')."""
    if app not in APPS:
        return 'nothing changed: app must be one of sonarr, radarr, lidarr'
    if seasons:
        if app != 'sonarr' or len(ids) != 1:
            return 'seasons is for sonarr, with ids = one series id'
        x = call('sonarr', '/series/%d' % ids[0])
        have = {z['seasonNumber'] for z in x['seasons']}
        if not set(seasons) <= have:
            return 'nothing changed: %s has seasons %s' % (x['title'], sorted(have))
        for z in x['seasons']:
            if z['seasonNumber'] in seasons:
                z['monitored'] = monitored
        x['monitored'] = x['monitored'] or monitored  # an unmonitored show downloads nothing
        call('sonarr', '/series/%d' % ids[0], x, method='PUT')
        eps = [e['id'] for e in call('sonarr', '/episode?seriesId=%d' % ids[0]) if e['seasonNumber'] in seasons]
        if eps:
            call('sonarr', '/episode/monitor', {'episodeIds': eps, 'monitored': monitored}, method='PUT')
        return '%s season %s of %s (%d episodes)' % ('monitored' if monitored else 'unmonitored', ', '.join(map(str, seasons)), x['title'], len(eps))
    if app == 'radarr':
        call('radarr', '/movie/editor', {'movieIds': ids, 'monitored': monitored}, method='PUT')
    elif app == 'sonarr' and kind != 'series':
        call('sonarr', '/episode/monitor', {'episodeIds': ids, 'monitored': monitored}, method='PUT')
    elif app == 'sonarr':
        call('sonarr', '/series/editor', {'seriesIds': ids, 'monitored': monitored}, method='PUT')
    elif kind == 'artist':
        for i in ids:
            a = call('lidarr', '/artist/%d' % i)
            a['monitored'] = monitored
            call('lidarr', '/artist/%d' % i, a, method='PUT')
    else:
        call('lidarr', '/album/monitor', {'albumIds': ids, 'monitored': monitored}, method='PUT')
    return '%s %d item(s)' % ('monitored' if monitored else 'unmonitored', len(ids))


@tool()
def set_profile(app: str, item_id: int, profile: str) -> str:
    """Change the quality profile of a radarr movie or sonarr series (by profile name), or the metadata
    profile of a lidarr artist."""
    if app == 'lidarr':
        p = [x for x in call('lidarr', '/metadataprofile') if x['name'].lower() == profile.lower()]
        if not p:
            raise ValueError('no metadata profile %r' % profile)
        a = call('lidarr', '/artist/%d' % item_id)
        a['metadataProfileId'] = p[0]['id']
        call('lidarr', '/artist/%d' % item_id, a, method='PUT')
        return 'artist %s -> %s' % (a['artistName'], p[0]['name'])
    p = [x for x in call(app, '/qualityprofile') if x['name'].lower() == profile.lower()]
    if not p:
        raise ValueError('no quality profile %r; have %s' % (profile, [x['name'] for x in call(app, '/qualityprofile')]))
    path = '/movie/%d' % item_id if app == 'radarr' else '/series/%d' % item_id
    obj = call(app, path)
    obj['qualityProfileId'] = p[0]['id']
    call(app, path, obj, method='PUT')
    return '%s -> %s' % (obj['title'], p[0]['name'])


def profile_id(app: str, name: str, kind: str = 'qualityprofile') -> int:
    have = call(app, '/' + kind)
    for p in have:
        if p['name'].lower() == name.lower():
            return p['id']
    raise ValueError('%s has no profile %r; it has %s' % (app, name, ', '.join(p['name'] for p in have)))


def chosen(cands: list[dict], term: str, year: int, by_id: bool, name: str = 'title') -> dict | str:
    """The one lookup result that is what was asked for, or a message listing the options. Never a near match."""
    if by_id:
        return cands[0] if cands else 'no match'
    same = [c for c in cands if norm(term) in (norm(c[name]), norm(c.get('originalTitle') or '')) and norm(term) and (not year or c.get('year') == year)]
    if len(same) == 1:
        return same[0]
    return out({'nothing_added': 'more than one title has that name' if same else 'no exact match', 'say which, by id (tmdb:, tvdb:, lidarr:) or exact name and year': [
        {k: c.get(k) for k in (name, 'year', 'tmdbId', 'tvdbId', 'foreignArtistId', 'disambiguation') if c.get(k)} for c in (same or cands)[:8]]}) if cands else 'no match'


def only_seasons(sid: int, seasons: list[int], search_now: bool) -> str:
    """Monitor exactly these seasons of a show just added, once Sonarr has loaded its episodes."""
    count = -1
    for _ in range(20):
        time.sleep(3)
        n = len(call('sonarr', '/episode?seriesId=%d' % sid))
        if n and n == count:
            break
        count = n
    x = call('sonarr', '/series/%d' % sid)
    x.update(monitored=True, monitorNewItems='none')  # a later season is not picked up by itself
    for z in x['seasons']:
        z['monitored'] = z['seasonNumber'] in seasons
    call('sonarr', '/series/%d' % sid, x, method='PUT')
    ok = False
    for _ in range(5):  # Sonarr applies its own add options a little later and can undo this, so look again until it holds
        eps = call('sonarr', '/episode?seriesId=%d' % sid)
        off = False
        for want in (True, False):
            ids = [e['id'] for e in eps if (e['seasonNumber'] in seasons) == want and e['monitored'] != want]
            if ids:
                off = True
                call('sonarr', '/episode/monitor', {'episodeIds': ids, 'monitored': want}, method='PUT')
        if eps and not off and ok:
            break
        ok = bool(eps) and not off
        time.sleep(5)
    if search_now:
        for n in seasons:
            call('sonarr', '/command', {'name': 'SeasonSearch', 'seriesId': sid, 'seasonNumber': n})
    last = call('sonarr', '/episode?seriesId=%d' % sid)
    on = sum(e['monitored'] for e in last)
    if not last or any(e['monitored'] != (e['seasonNumber'] in seasons) for e in last):
        return 'NOT CONFIRMED: the monitored episodes do not match season %s yet (%d monitored); check with find, then set_monitored' % (', '.join(map(str, seasons)), on)
    return 'monitoring only season %s (%d episodes)%s' % (', '.join(map(str, seasons)), on, ', searching' if search_now else '')


def pick_albums(artist: int, titles: list[str], search_now: bool) -> str:
    """Monitor these albums of an artist, once Lidarr has loaded them. All or nothing: an unclear title changes nothing."""
    have: list[dict] = []
    for _ in range(30):
        now = call('lidarr', '/album?artistId=%d' % artist)
        if now and len(now) == len(have):
            break
        have = now
        time.sleep(3)
    ids, unclear = [], {}
    for x in titles:
        hit = [b for b in have if norm(b['title']) == norm(x) != ''] or [b for b in have if x.strip() and named(x, b['title'])]
        if len(hit) == 1:
            ids.append(hit[0]['id'])
        else:
            unclear[x] = ['%s [%s, %s] id %d' % (b['title'], b.get('albumType'), (b.get('releaseDate') or '')[:4], b['id']) for b in (hit or have)[:40]]
    if unclear:
        return out({'no album monitored; unclear titles': unclear, 'next': 'use set_monitored and search with the album ids'})
    a = call('lidarr', '/artist/%d' % artist)
    if not a['monitored']:
        a['monitored'] = True
        call('lidarr', '/artist/%d' % artist, a, method='PUT')
    call('lidarr', '/album/monitor', {'albumIds': ids, 'monitored': True}, method='PUT')
    if search_now:
        call('lidarr', '/command', {'name': 'AlbumSearch', 'albumIds': ids})
    return 'monitoring %s%s' % (', '.join('%s (album id %d)' % (b['title'], b['id']) for b in have if b['id'] in ids), ', searching' if search_now else '')


@tool()
def add(app: str, term: str, profile: str = '', search_now: bool = False, year: int = 0,
        lidarr_monitor: str = 'none', series_type: str = '', seasons: list[int] | None = None,
        albums: list[str] | None = None) -> str:
    """Add a title the user chose. radarr: movie by name or 'tmdb:<id>'; sonarr: series by name or
    'tvdb:<id>'; lidarr: artist by name or
    'lidarr:<musicbrainz id>'. Only an exact name is added; otherwise it lists the options. profile: quality profile (radarr/sonarr) or
    metadata profile (lidarr); empty for the usual one.
    lidarr_monitor: none (then monitor chosen albums with set_monitored), latest, all.
    series_type: standard or anime (sonarr). seasons: monitor (and search) only these seasons (sonarr).
    albums: monitor (and search) these albums by title (lidarr); also works for an artist already in the library. Returns the new id."""
    if app == 'radarr':
        q = '/movie/lookup/tmdb?tmdbId=%s' % term[5:] if term.startswith('tmdb:') else '/movie/lookup?term=' + urllib.parse.quote(term)
        cands = call('radarr', q)
        cands = cands if isinstance(cands, list) else [cands]
        c = chosen(cands, term, year, term.startswith(('tmdb:', 'tvdb:')))
        if isinstance(c, str):
            return c
        if c.get('id'):
            return 'already in library: id %d' % c['id']
        pid = profile_id('radarr', profile or VIDEO_PROFILE)
        c.update(qualityProfileId=pid, rootFolderPath=call('radarr', '/rootfolder')[0]['path'], monitored=True,
                 minimumAvailability='released', addOptions={'searchForMovie': search_now})
        r = call('radarr', '/movie', c)
        return 'added %s (%s) id %d' % (r['title'], r['year'], r['id'])
    if app == 'sonarr':
        q = 'tvdb:' + term[5:] if term.startswith('tvdb:') else term
        cands = call('sonarr', '/series/lookup?term=' + urllib.parse.quote(q))
        c = chosen(cands, term, year, term.startswith(('tmdb:', 'tvdb:')))
        if isinstance(c, str):
            return c
        if c.get('id'):
            return 'already in library: id %d%s' % (c['id'], '; nothing changed, use set_monitored with seasons' if seasons else '')
        pid = profile_id('sonarr', profile or VIDEO_PROFILE)
        c.update(qualityProfileId=pid, rootFolderPath=call('sonarr', '/rootfolder')[0]['path'], monitored=True,
                 seasonFolder=True, seriesType=series_type or c.get('seriesType') or 'standard',
                 addOptions={'searchForMissingEpisodes': search_now and not seasons, 'monitor': 'none' if seasons else 'all'})
        have = {z['seasonNumber'] for z in c.get('seasons', [])}
        if seasons and not set(seasons) <= have:
            return 'not added: %s has seasons %s' % (c['title'], sorted(have))
        r = call('sonarr', '/series', c)
        if seasons:
            return 'added %s (%s) id %d; %s' % (r['title'], r['year'], r['id'], only_seasons(r['id'], seasons, search_now))
        return 'added %s (%s) id %d' % (r['title'], r['year'], r['id'])
    c = chosen(call('lidarr', '/artist/lookup?term=' + urllib.parse.quote(term)), term, 0, term.startswith('lidarr:'), 'artistName')
    if isinstance(c, str):
        return c
    if c.get('id'):
        return 'already in library: id %d%s' % (c['id'], '; ' + pick_albums(c['id'], albums, search_now) if albums else '')
    if albums:
        lidarr_monitor = 'none'
    ref = call('lidarr', '/artist')[0]
    mp = profile_id('lidarr', profile or MUSIC_PROFILE, 'metadataprofile')
    c.update(qualityProfileId=ref['qualityProfileId'], metadataProfileId=mp, rootFolderPath=ref['rootFolderPath'],
             monitored=True, monitorNewItems='none' if lidarr_monitor == 'none' else 'new',
             addOptions={'monitor': lidarr_monitor, 'searchForMissingAlbums': search_now and not albums})
    r = call('lidarr', '/artist', c)
    if lidarr_monitor == 'none':  # adding with monitor=none leaves the artist itself unmonitored; fix that
        time.sleep(3)
        a = call('lidarr', '/artist/%d' % r['id'])
        a['monitored'] = True
        call('lidarr', '/artist/%d' % r['id'], a, method='PUT')
    if albums:
        return 'added artist %s id %d; %s' % (r['artistName'], r['id'], pick_albums(r['id'], albums, search_now))
    return 'added artist %s id %d (albums load in a few seconds; then use find + set_monitored + search)' % (r['artistName'], r['id'])


@tool(AUTOIMPORT)
def lidarr_autoimport(apply: bool = False) -> str:
    """Import Lidarr downloads stuck on unparseable names, using the script in LIDARR_AUTOIMPORT:
    apply=False plans only; apply=True imports, validates, rescans Plex and logs. Use this instead of
    hand imports; ask the user about anything it skips or fails."""
    if apply:
        changed('ran lidarr-autoimport.py --apply')
    r = subprocess.run(['python3', AUTOIMPORT] + (['--apply'] if apply else []), capture_output=True, text=True, timeout=900)
    return out((r.stdout + ('\nSTDERR: ' + r.stderr[-1500:] if r.returncode else '')).strip())


@tool()
def plex_rescan(app: str, folder: str = '') -> str:
    """Ask Plex to rescan. app picks the library (radarr movies, sonarr tv, lidarr music). folder: the
    app's path for the item (e.g. '/data/Some Artist') or empty for the whole library. Needed after manual
    imports; the apps only notify Plex on their own automatic imports."""
    sec = section({'radarr': 'movie', 'sonarr': 'show', 'lidarr': 'artist'}[app])
    path = ''
    if folder:
        if not folder.startswith(ROOTS[app]):
            raise ValueError("folder must be the app's own path, under %s" % ROOTS[app])
        path = '?path=' + urllib.parse.quote((PLEX_ROOTS[app] + folder[len(ROOTS[app]):]).rstrip('/'))
    plex('/library/sections/%s/refresh%s' % (sec, path))
    return 'Plex rescan started%s' % (' for ' + urllib.parse.unquote(path[6:]) if path else '')


# ---------------------------------------------------------------- titles
SECTIONS: dict[str, str] = {}


def section(kind: str) -> str:
    """Plex's number for its first movie, show or artist library."""
    if kind not in SECTIONS:
        found = [x['key'] for x in plex('/library/sections')['Directory'] if x['type'] == kind]
        if not found:
            raise RuntimeError('Plex has no %s library' % kind)
        SECTIONS[kind] = found[0]
    return SECTIONS[kind]


def norm(s: str) -> str:
    """For comparing names: case, accents and punctuation dropped, '&' read as 'and', other scripts kept."""
    s = unicodedata.normalize('NFKD', re.sub(r"['’]", '', s)).casefold().replace('&', ' and ')
    s = ''.join(c for c in s if not 0x300 <= ord(c) <= 0x36f)
    return re.sub(r'[\W_]+', ' ', unicodedata.normalize('NFC', s)).strip()


def named(term: str, name: str) -> bool:
    """Whether name contains term. A term that is only punctuation matches as typed, never everything."""
    return norm(term) in norm(name) if norm(term) else term.casefold().strip() in name.casefold()


def guids(m: dict) -> dict[str, str]:
    return dict(g['id'].split('://', 1) for g in m.get('Guid', []))


@tool()
def plex_item(title: str, limit: int = 5) -> str:
    """What Plex really has for a movie or show (title text, or a Plex id): match, files, resolution, codecs, audio and
    subtitle languages; per season for shows. Also music artists and albums: albums, tracks and audio format. Use this before saying anything about the quality of what the user has."""
    hits = []
    if title.isdigit():   # a Plex id, or a title that is a number (1917, 300): both are looked for
        try: hits = [plex('/library/metadata/%s?includeGuids=1' % title)['Metadata'][0]]
        except Exception: pass   # noqa: BLE001, E701  no such id
    hits += [m for kind, typ in (('movie', 1), ('show', 2)) for m in plex('/library/sections/%s/all?type=%d&includeGuids=1' % (section(kind), typ)).get('Metadata', [])
             if title.strip() and (m['title'].strip() == title.strip() if title.isdigit() else named(title, m['title'])) and m['ratingKey'] not in {h['ratingKey'] for h in hits}]
    if not title.isdigit() and 'lidarr' in APPS:
        hits += [m for typ in (8, 9) for m in plex('/library/sections/%s/all?type=%d&includeGuids=1' % (section('artist'), typ)).get('Metadata', [])
                 if title.strip() and named(title, m['title'])]
    hits.sort(key=lambda m: len(m['title']))
    res = []
    for h in hits[:limit]:
        m = plex('/library/metadata/%s?includeGuids=1' % h['ratingKey'])['Metadata'][0]
        r: dict[str, Any] = {'plex_id': m['ratingKey'], 'title': m['title'], 'year': m.get('year'), 'type': m['type'],
                             'match': guids(m) or 'NOT MATCHED: ' + m.get('guid', ''), 'views': m.get('viewCount', 0)}
        if m['type'] in ('artist', 'album'):
            tracks = plex('/library/metadata/%s/%s' % (m['ratingKey'], 'children' if m['type'] == 'album' else 'allLeaves')).get('Metadata', [])
            albums: dict[str, dict] = {}
            for x in tracks:
                z = albums.setdefault(x.get('parentTitle') or '?', {'artist': x.get('grandparentTitle'), 'tracks': 0, 'format': {}})
                z['tracks'] += 1
                for md in x.get('Media', [])[:1]:
                    k = '%s %s kbps' % (md.get('audioCodec'), md.get('bitrate'))
                    z['format'][k] = z['format'].get(k, 0) + 1
            for z in albums.values():   # lossless and VBR files each have their own bitrate: show the spread
                if len(z['format']) > 3:
                    kb = [int(k.split()[1]) for k in z['format'] if k.split()[1].isdigit()]
                    z['format'] = '%s, %s-%s kbps' % ('/'.join(sorted({k.split()[0] for k in z['format']})), min(kb, default='?'), max(kb, default='?'))
            r['albums'] = albums
        elif m['type'] == 'movie':
            r['files'] = []
            for md in m.get('Media', []):
                for part in md['Part']:
                    st = part.get('Stream', [])
                    r['files'].append({
                        'file': part.get('file'), 'gb': round(part.get('size', 0) / 1e9, 2), 'size': '%sx%s' % (md.get('width'), md.get('height')),
                        'video': md.get('videoCodec'), 'minutes': round(md.get('duration', 0) / 60000),
                        'audio': [x.get('extendedDisplayTitle') or x.get('displayTitle') for x in st if x['streamType'] == 2],
                        'subtitles': [x.get('extendedDisplayTitle') or x.get('displayTitle') for x in st if x['streamType'] == 3]})
        else:
            seasons: dict[int, dict] = {}
            for e in plex('/library/metadata/%s/allLeaves' % m['ratingKey']).get('Metadata', []):
                z = seasons.setdefault(e.get('parentIndex', 0), {'episodes': 0, 'gb': 0.0, 'video': {}})
                z['episodes'] += 1
                for md in e.get('Media', [])[:1]:
                    k = '%sx%s %s' % (md.get('width'), md.get('height'), md.get('videoCodec'))
                    z['video'][k] = z['video'].get(k, 0) + 1
                    z['gb'] = round(z['gb'] + sum(x.get('size', 0) for x in md['Part']) / 1e9, 2)
            r['seasons'] = seasons
        res.append(r)
    return out({'found': len(hits), 'items': res})


@tool()
def plex_match(plex_id: int, tmdb: int = 0, tvdb: int = 0, confirm: bool = False) -> str:
    """Fix a wrong Plex match by exact id: tmdb for a movie, tvdb for a show. Without confirm it only says what would
    happen. Checks the result."""
    path = '/library/metadata/%d' % plex_id
    m = plex(path + '?includeGuids=1')['Metadata'][0]
    key, want = ('tmdb', tmdb) if m['type'] == 'movie' else ('tvdb', tvdb)
    if m['type'] not in ('movie', 'show') or not want:
        return 'needs tmdb for a movie or tvdb for a show; this is a %s' % m['type']
    if guids(m).get(key) == str(want):
        return 'already matched to %s %s: %s (%s)' % (key, want, m['title'], m.get('year'))
    r = plex(path + '/matches?manual=1&title=%s-%d&agent=tv.plex.agents.%s&language=en-US' % (key, want, 'movie' if key == 'tmdb' else 'series')).get('SearchResult', [])
    if len(r) != 1:
        return 'nothing changed: %d results for %s %d' % (len(r), key, want)
    to = '%s (%s)' % (r[0]['name'], r[0].get('year'))
    if not confirm:
        return 'would rematch %s (%s) to %s; call again with confirm=True' % (m['title'], m.get('year'), to)
    plex(path + '/match?guid=%s&name=%s' % (urllib.parse.quote(r[0]['guid'], safe=''), urllib.parse.quote(r[0]['name'])), 'PUT')
    for _ in range(20):
        time.sleep(1.5)
        n = plex(path + '?includeGuids=1')['Metadata'][0]
        if guids(n).get(key) == str(want):
            return 'rematched to %s (%s)' % (n['title'], n.get('year'))
    return 'NOT CONFIRMED: Plex took the match but does not show %s %d yet; check with plex_item' % (key, want)


PLANNED: dict = {}   # what grab_best last showed, so confirm grabs that and nothing else


@tool()
def grab_best(app: str, item_id: int, season: int = 0, max_gb: float = 0, confirm: bool = False) -> str:
    """Pick the best seeded 1080p release that is not a remux and that the app does not reject (dubs, wrong title), and grab it with
    confirm=True. radarr: movie id, up to 15 GB. sonarr: series id and season, up to 30 GB; a season pack, or one
    release per episode, for the aired episodes without a file. max_gb lowers the limit."""
    if app == 'radarr':
        rel = call(app, '/release?movieId=%d' % item_id, timeout=300)
        r = picks.movie([x for x in rel if not max_gb or x['size'] <= max_gb * 1e9])
        rs = [r] if r else []
    elif app == 'sonarr' and season:
        eps = [e for e in call(app, '/episode?seriesId=%d' % item_id) if e['seasonNumber'] == season]
        wanted = {e['episodeNumber'] for e in eps if picks.aired(e) and not e['hasFile']}
        if not wanted:
            return 'nothing to grab: no aired episode of season %d is without a file' % season
        rel = call(app, '/release?seriesId=%d&seasonNumber=%d' % (item_id, season), timeout=300)
        rs = picks.season(rel, season, wanted, any(e['hasFile'] for e in eps)) or []
        if max_gb and sum(r['size'] for r in rs) > max_gb * 1e9:
            return 'best choice is %.1f GB, over max_gb' % (sum(r['size'] for r in rs) / 1e9)
    else:
        return 'app must be radarr, or sonarr with a season'
    if not rs:
        return 'no suitable release among %d; see `releases` for why' % len(rel)
    show = [{'title': r['title'], 'gb': round(r['size'] / 1e9, 1), 'seeders': r.get('seeders'), 'quality': r['quality']['quality']['name'],
             'languages': [x['name'] for x in r.get('languages', [])], 'indexer': r['indexer']} for r in rs]
    plan_key = (app, item_id, season)
    if not confirm:
        PLANNED[plan_key] = [r['guid'] for r in rs]
        return out({'would_grab': show, 'note': 'call again with confirm=True'})
    if PLANNED.get(plan_key) not in (None, [r['guid'] for r in rs]):
        PLANNED[plan_key] = [r['guid'] for r in rs]
        return out({'not_grabbed': 'the best choice changed since it was shown', 'would_grab_now': show, 'note': 'show this to the user; confirm=True again grabs it'})
    PLANNED.pop(plan_key, None)
    done = []
    for r, s in zip(rs, show):
        try:
            call(app, '/release', {'guid': r['guid'], 'indexerId': r['indexerId']})
            done.append(s)
        except RuntimeError as e:
            return out({'grabbed': done, 'FAILED': s, 'error': str(e)})
    return out({'grabbed': done})


# POSTERS holds backup/, check.py (the daily check's approved list) and venv/ (a Python with Pillow)
SHEET = """
import sys, json
from io import BytesIO
from PIL import Image, ImageDraw
items = json.load(open(sys.argv[1]))
S = Image.new('RGB', (1600, 245 * ((len(items) + 9) // 10)))
d = ImageDraw.Draw(S)
for k, (label, f) in enumerate(items):
    at = (k % 10 * 160, k // 10 * 245)
    S.paste(Image.open(f).convert('RGB').resize((156, 234)), at)
    d.rectangle((at[0], at[1], at[0] + 8 * len(label) + 4, at[1] + 14), fill='black')
    d.text((at[0] + 3, at[1] + 1), label, fill='yellow')
S.save(sys.argv[2], quality=88)
"""


def plex_bytes(path: str) -> bytes:
    with urllib.request.urlopen(urllib.request.Request(PLEX[0] + path, headers={'X-Plex-Token': PLEX[1]}), timeout=60) as f:
        return f.read()


@tool(POSTERS)
def set_poster(plex_id: int, pick: int = -1, undo: bool = False, confirm: bool = False) -> str:
    """Change a movie's, show's or season's Plex poster. First call with only plex_id: draws its numbered candidates (NOW = the current
    one) on a sheet; Read that image. Then SHOW THE USER the choice and get their answer before pick=<number>, confirm=True: their rule
    is no poster change unseen. The first poster ever replaced is kept; undo=True with confirm=True puts it back. Records the new poster as approved for
    the daily poster check."""
    import shutil
    import tempfile
    p = '/library/metadata/%d' % plex_id
    m = plex(p)['Metadata'][0]
    name, kept = '%s (%s)' % (m['title'], m.get('year')), '%s/backup/%d.jpg' % (POSTERS, plex_id)
    if undo:
        if not os.path.exists(kept):
            return 'no saved poster for %s' % name
        if not confirm:
            return 'would restore the original poster of %s; call again with confirm=True' % name
        data: bytes | None = open(kept, 'rb').read()
        path = p + '/posters'
    else:
        found = plex(p + '/posters').get('Metadata', [])
        if pick < 0:
            for old in os.listdir(tempfile.gettempdir()):
                if old.startswith('posters-%d-' % plex_id) and os.path.isdir(os.path.join(tempfile.gettempdir(), old)):
                    shutil.rmtree(os.path.join(tempfile.gettempdir(), old), ignore_errors=True)  # earlier sheets
            d = tempfile.mkdtemp(prefix='posters-%d-' % plex_id)
            from concurrent.futures import ThreadPoolExecutor

            def get(a: tuple) -> list | None:
                try:
                    u = a[1] or ''
                    raw = urllib.request.urlopen(u.replace('/original/', '/w342/'), timeout=40).read() if u.startswith('http') else plex_bytes(u)
                    f = '%s/%s.jpg' % (d, a[0])
                    open(f, 'wb').write(raw)
                    return [a[0], f]
                except Exception:
                    return None
            with ThreadPoolExecutor(6) as ex:
                got = [x for x in ex.map(get, [('NOW', m.get('thumb'))] + [(str(i), x.get('thumb') or x['key']) for i, x in enumerate(found[:49])]) if x]
            json.dump(got, open(d + '/items.json', 'w'))
            json.dump([x.get('ratingKey') or x['key'] for x in found], open(d + '/keys.json', 'w'))
            subprocess.run([POSTERS + '/venv/bin/python', '-c', SHEET, d + '/items.json', d + '/sheet.jpg'], check=True, capture_output=True, timeout=120)
            return out({'title': name, 'candidates': len(found), 'drawn': len(got) - 1, 'sheet': d + '/sheet.jpg', 'next': 'Read the sheet, show the user, then pick=<number>'})
        sheets = [x for x in os.listdir(tempfile.gettempdir()) if x.startswith('posters-%d-' % plex_id)]
        if not sheets or not os.path.exists(kept_keys := os.path.join(tempfile.gettempdir(), sheets[0], 'keys.json')):
            return 'draw the sheet first (no pick), so the number means the poster the user saw'
        keys = json.load(open(kept_keys))  # Plex can reorder its list, so the number counts on the sheet that was shown
        if pick >= len(keys):
            return 'no candidate %d; there are %d' % (pick, len(keys))
        key = str(keys[pick])
        if key not in {str(x.get('ratingKey') or x['key']) for x in found}:
            return 'Plex no longer offers that poster; draw the sheet again'
        if not confirm:
            return 'would set candidate %d (%s) on %s; call again with confirm=True once the user has seen it' % (pick, key if key.startswith('http') else 'a poster already in Plex', name)
        if not os.path.exists(kept) and m.get('thumb'):
            raw = plex_bytes(m['thumb'])
            open(kept, 'wb').write(raw)
            json.dump({k: m.get(k) for k in ('title', 'year', 'guid', 'thumb')}, open(kept[:-3] + 'json', 'w'))
        data, path = None, p + '/posters?url=' + urllib.parse.quote(key, safe='')
        if not key.startswith('http'):
            path = p + '/poster?url=' + urllib.parse.quote(key, safe='')
    method = 'PUT' if '/poster?' in path else 'POST'
    changed('plex poster of %s' % name)
    urllib.request.urlopen(urllib.request.Request(PLEX[0] + path, data=data, method=method, headers={'X-Plex-Token': PLEX[1]}), timeout=90).read()
    for _ in range(10):
        time.sleep(1.5)
        if plex(p)['Metadata'][0].get('thumb') != m.get('thumb'):
            break
    else:
        return 'NOT CONFIRMED: Plex still shows the same poster for %s' % name
    ok = ''
    if m['type'] in ('movie', 'show'):
        done = subprocess.run([POSTERS + '/check.py', '--accept', str(plex_id)], capture_output=True, text=True, timeout=180)
        ok = '; recorded as approved' if done.returncode == 0 else '; NOT recorded for the daily check: ' + scrub(done.stdout + done.stderr)[-200:]
    return '%s poster of %s%s' % ('restored the original' if undo else 'changed the', name, ok)


@tool()
def remove_title(app: str, item_id: int, exclude: bool = False, confirm: bool = False) -> str:
    """Delete a movie (radarr), a whole show (sonarr) or an artist (lidarr) WITH ITS FILES, cancelling its downloads. Permanent. Without confirm it lists
    what would go: show that to the user first. exclude=True also stops lists and a request bot adding it again.
    Refuses while one of its downloads is protected by the seeding rule. Finished torrents keep seeding.
    For part of a show or an artist use delete_files."""
    if app not in APPS:
        return 'app must be radarr, sonarr or lidarr'
    kind, ref = {'radarr': ('movie', 'movieId'), 'sonarr': ('series', 'seriesId'), 'lidarr': ('artist', 'artistId')}[app]
    m = call(app, '/%s/%d' % (kind, item_id))
    stat = m.get('statistics') or {}
    queue_ = {}
    for q in queue_of(app):
        if q.get(ref) == item_id:
            queue_.setdefault((q.get('downloadId') or str(q['id'])).lower(), q)
    plan = {'title': m.get('title') or m.get('artistName'), 'year': m.get('year'), 'folder': m.get('path'), 'gb': round((stat.get('sizeOnDisk') or m.get('sizeOnDisk') or 0) / 1e9, 2),
            'files': stat.get('episodeFileCount', stat.get('trackFileCount', stat.get('movieFileCount', int(bool(m.get('hasFile')))))), 'downloads_to_cancel': [q['title'] for q in queue_.values()], 'exclude': exclude}
    if queue_:
        torrents = deluge_rpc(('core.get_torrents_status', {}, TORRENT_KEYS))[0]
        why = [seed_protection(torrents[h], q.get('indexer') or '') for h, q in queue_.items() if h in torrents]
        plan['refused'] = [w for w in why if w]
        if plan['refused']:
            return out(plan)
    if not confirm:
        return out({'would_delete': plan, 'note': 'permanent; call again with confirm=True'})
    for q in queue_.values():
        call(app, '/queue/%d?removeFromClient=true&blocklist=false&skipRedownload=true' % q['id'], method='DELETE')
    call(app, '/%s/%d?deleteFiles=true&%s=%s' % (kind, item_id, 'addImportExclusion' if app == 'radarr' else 'addImportListExclusion', str(exclude).lower()), method='DELETE')
    left = any(x['id'] == item_id for x in call(app, '/' + kind))
    plex_rescan(app)
    return out({'deleted' if not left else 'STILL THERE': plan, 'plex': 'rescan started'})


@tool()
def library_check(titles: list[str]) -> str:
    """For each title ('Heat (1995)' or 'Heat'), movies and shows: in Plex, downloading, known without a file, excluded, or not there.
    Use before recommending or adding anything."""
    mv, sh = call('radarr', '/movie'), call('sonarr', '/series')
    busy = {('m', q.get('movieId')) for q in call('radarr', '/queue?pageSize=1000')['records']} | {('s', q.get('seriesId')) for q in call('sonarr', '/queue?pageSize=1000')['records']}
    ex = [(x['movieTitle'], x.get('movieYear')) for x in call('radarr', '/exclusions')] + [(x['title'], None) for x in call('sonarr', '/importlistexclusion')]
    px = [(m['title'], m.get('year'), k) for k in ('movie', 'show') for m in plex('/library/sections/%s/all' % section(k)).get('Metadata', [])]
    res = {}
    for t in titles:
        g = re.match(r'(.*?)\s*\((\d{4})\)\s*$', t)
        want, year = (norm(g[1]), int(g[2])) if g else (norm(t), 0)
        ok = lambda n, y: bool(want) and norm(n) == want and (not year or not y or abs(y - year) <= 1)
        r = ['in Plex: %s (%s), %s' % p for p in px if ok(p[0], p[1])]
        for m in mv:
            if ok(m['title'], m['year']) or ok(m.get('originalTitle') or '', m['year']):
                r.append('Radarr id %d: %s (%d), %s' % (m['id'], m['title'], m['year'], 'downloading' if ('m', m['id']) in busy else 'has file' if m['hasFile'] else 'no file'))
        for m in sh:
            if ok(m['title'], m['year']):
                s = m['statistics']
                r.append('Sonarr id %d: %s (%d), %d of %d episodes%s' % (m['id'], m['title'], m['year'], s['episodeFileCount'], s['totalEpisodeCount'], ', downloading' if ('s', m['id']) in busy else ''))
        r += ['EXCLUDED: %s (%s)' % x for x in ex if ok(*x)]
        res[t] = r or 'not in the library'
    return out(res)


# ---------------------------------------------------------------- files, packs, upkeep
MIN_FREE_GB = float(env.get('MIN_FREE_GB') or 200)  # never fill the library disk past this


def ep_keys(name: str) -> list[tuple[int, int]]:
    """'Show.S07E25E26.mkv' or 'S07E25-E26' -> [(7, 25), (7, 26)]; also 'Season.2.Episode.01' -> [(2, 1)]"""
    m = re.search(r'(?i)(?<![a-z0-9])S(\d{1,2})((?:[ ._-]?E\d{1,3})+)(?!\d)', name)
    if m:
        return [(int(m[1]), int(x)) for x in re.findall(r'(?i)E(\d{1,3})', m[2])]
    m = re.search(r'(?i)(?<![a-z0-9])Season[ ._-]?(\d{1,2})[ ._-]+(?:Episode|Ep)[ ._-]?(\d{1,3})(?!\d)', name)
    return [(int(m[1]), int(m[2]))] if m else []


def one_series(series: str) -> dict:
    """A Sonarr show from its id or title."""
    if series.strip().isdigit():
        return call('sonarr', '/series/%d' % int(series))
    hits = [x for x in call('sonarr', '/series') if series.strip() and named(series, x['title'])]
    exact = [x for x in hits if norm(x['title']) == norm(series) != '']
    hits = exact or hits
    if len(hits) != 1:
        raise ValueError('%s shows match %r: %s' % (len(hits), series, ', '.join('%s (%s) id %d' % (x['title'], x['year'], x['id']) for x in hits[:8])))
    return hits[0]


def torrent_data(h: str) -> dict:
    t = deluge_rpc(('core.get_torrents_status', {}, TORRENT_KEYS))[0].get(h.lower())
    if not t:
        raise ValueError('no such torrent in Deluge')
    return t


def plex_subs(items: list[dict]) -> dict[str, list[str]]:
    """Plex id -> subtitles Plex has for it, inside the file or beside it ('eng', 'eng (separate)', 'unlabelled')."""
    res = {}
    for i in range(0, len(items), 50):
        for m in plex('/library/metadata/' + ','.join(x['ratingKey'] for x in items[i:i + 50])).get('Metadata', []):
            res[m['ratingKey']] = sorted({(x.get('languageCode') or 'unlabelled') + (' (separate)' if x.get('key') else '')
                                          for d in m.get('Media', []) for q in d['Part'] for x in q.get('Stream', []) if x['streamType'] == 3})
    return res


def plex_episode_subs(tvdb: int, seasons: set[int] | None = None, title: str = '', year: int = 0) -> dict[tuple[int, int], list[str]]:
    """(season, episode) -> subtitles, for the Plex show with this TVDB id, or else the only one with this title and year (TVDB has some shows twice)."""
    shows = plex('/library/sections/%s/all?type=2&includeGuids=1' % section('show')).get('Metadata', [])
    hits = [x for x in shows if guids(x).get('tvdb') == str(tvdb)]
    if not hits and title:
        same = [x for x in shows if norm(x['title']) == norm(title) != '' and x.get('year') == year]
        hits = same if len(same) == 1 else []
    if not hits:
        return {}
    eps = [e for e in plex('/library/metadata/%s/allLeaves' % hits[0]['ratingKey']).get('Metadata', []) if seasons is None or e.get('parentIndex') in seasons]
    subs = plex_subs(eps)
    return {(e.get('parentIndex', 0), e.get('index', 0)): subs.get(e['ratingKey'], []) for e in eps}


@tool()
def show_files(series: str, season: int = -1) -> str:
    """A show's real files in Sonarr, by season: episodes held and missing, quality, resolution, codec, size, audio and subtitle
    languages (subtitles as Plex sees them, so separate files count). series: title or Sonarr id. season: list that season file by
    file. Check this before saying what the user has or replacing anything."""
    s = one_series(series)
    eps = call('sonarr', '/episode?seriesId=%d' % s['id'])
    files = {f['id']: f for f in call('sonarr', '/episodefile?seriesId=%d' % s['id'])}
    seen = plex_episode_subs(s['tvdbId'], {season} if season >= 0 else None, s['title'], s['year'])
    of_file: dict[int, list] = {}
    for e in eps:
        if e['hasFile']:
            k = (e['seasonNumber'], e['episodeNumber'])
            of_file.setdefault(e['episodeFileId'], seen.get(k, ['not in Plex yet']))
    now = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
    res: dict[int, dict] = {}
    for n in sorted({e['seasonNumber'] for e in eps}):
        if season >= 0 and n != season:
            continue
        mine = [e for e in eps if e['seasonNumber'] == n]
        ids = {e['episodeFileId'] for e in mine if e['hasFile']}
        fs = [files[i] for i in ids if i in files]

        def tally(get: Any) -> dict:
            c: dict[str, int] = {}
            for f in fs:
                k = str(get(f) or 'none')
                c[k] = c.get(k, 0) + 1
            return c
        mi = lambda f: f.get('mediaInfo') or {}
        res[n] = {'episodes': len(mine), 'have': sum(e['hasFile'] for e in mine), 'files': len(fs), 'gb': round(sum(f['size'] for f in fs) / 1e9, 1),
                  'missing': [e['episodeNumber'] for e in mine if not e['hasFile'] and (e.get('airDateUtc') or '9') <= now],
                  'not_aired': sum(1 for e in mine if not e['hasFile'] and (e.get('airDateUtc') or '9') > now),
                  'monitored': sum(e['monitored'] for e in mine),
                  'quality': tally(lambda f: f['quality']['quality']['name']), 'video': tally(lambda f: '%s %s' % (mi(f).get('resolution'), mi(f).get('videoCodec'))),
                  'group': tally(lambda f: f.get('releaseGroup')), 'audio': tally(lambda f: mi(f).get('audioLanguages')),
                  'subtitles': tally(lambda f: ', '.join(of_file.get(f['id'], [])))}
        if season >= 0:
            res[n]['list'] = [{'episodes': sorted(e['episodeNumber'] for e in mine if e['episodeFileId'] == f['id']), 'file': f['relativePath'],
                               'gb': round(f['size'] / 1e9, 2), 'quality': f['quality']['quality']['name'], 'audio': mi(f).get('audioLanguages'),
                               'subtitles': of_file.get(f['id'], [])} for f in sorted(fs, key=lambda f: f['relativePath'])]
    return out({'id': s['id'], 'title': s['title'], 'year': s['year'], 'folder': s['path'], 'seasons': res})


def cleanup_safe(t: dict) -> bool:
    """The apps remove a torrent themselves once it is imported and has stopped at its ratio; never let that reach a protected one."""
    return not (seed_protection(t) and ratio_stop(t))


EXTRAS = os.path.join(HERE, 'extras-setting.json')  # Sonarr's own values while they are changed; a restart picks it up


def save_extras(d: dict) -> None:
    with open(EXTRAS + '.tmp', 'w') as f:   # whole or not at all: a half-written file would stop the server starting
        json.dump(d, f)
    os.replace(EXTRAS + '.tmp', EXTRAS)


def extras_on() -> bool:
    """Make Sonarr import .srt files beside videos. True if that changed its settings (the old ones are kept in EXTRAS)."""
    if os.path.exists(EXTRAS):
        raise RuntimeError('another subtitle import is still running; wait for it (import_status)')
    mm = call('sonarr', '/config/mediamanagement')
    ext = [x.strip() for x in (mm.get('extraFileExtensions') or '').split(',') if x.strip()]
    if mm['importExtraFiles'] and 'srt' in ext:
        return False
    save_extras({k: mm.get(k) for k in ('importExtraFiles', 'extraFileExtensions')})
    mm.update(importExtraFiles=True, extraFileExtensions=','.join(ext if 'srt' in ext else ext + ['srt']))
    try:
        call('sonarr', '/config/mediamanagement/%d' % mm['id'], mm, method='PUT')
    except Exception:
        threading.Thread(target=extras_back, args=(0,), daemon=True).start()  # it may have gone through all the same
        raise
    return True


def extras_back(command: int) -> None:
    """Wait for the import to end, then put Sonarr's settings back."""
    for _ in range(2000):  # keeps trying through Sonarr restarts
        try:
            if command:
                try:
                    if call('sonarr', '/command/%d' % command)['status'] in ('queued', 'started'):
                        time.sleep(10)
                        continue
                except RuntimeError as e:
                    if 'HTTP 404' not in str(e):  # 404: finished and forgotten
                        raise
            if not os.path.exists(EXTRAS):
                return
            old = json.load(open(EXTRAS))
            mm = call('sonarr', '/config/mediamanagement')
            mm.update({k: old[k] for k in ('importExtraFiles', 'extraFileExtensions')})
            call('sonarr', '/config/mediamanagement/%d' % mm['id'], mm, method='PUT')
            os.remove(EXTRAS)
            return
        except Exception:  # noqa: BLE001
            time.sleep(10)


@tool()
def import_movie(torrent_hash: str, movie_id: int, replace: bool = False, confirm: bool = False, name: str = '') -> str:
    """Import a finished movie torrent Radarr could not match, as this Radarr movie id. Takes the one main video; copies, so the
    torrent keeps seeding. Without confirm: the plan only; check that file and title belong together. replace=True if the movie already has a file (ask the user).
    name: for a download whose torrent has already left Deluge: its exact file or folder name in the finished folder, with torrent_hash ''.
    Follow with `import_status`, then check with `plex_item`."""
    if bool(name) == bool(torrent_hash):
        return 'nothing done: give torrent_hash, or name for a finished download no longer in Deluge'
    if name:
        if '/' in name or '\\' in name or name in ('.', '..'):
            return 'nothing done: name is only the file or folder name'
        if any(x['name'] == name for x in deluge_rpc(('core.get_torrents_status', {}, TORRENT_KEYS))[0].values()):
            return 'nothing done: that torrent is still in Deluge; use its torrent_hash'
        t = {'name': name, 'progress': 100, 'save_path': FINISHED}
    else:
        t = torrent_data(torrent_hash)
    if t['progress'] < 100 or t['save_path'].rstrip('/') != FINISHED:
        return 'not ready: %.1f%% done, in %s (needs 100%% and %s; see deluge_to_finished)' % (t['progress'], t['save_path'], FINISHED)
    m = call('radarr', '/movie/%d' % movie_id)
    if m['hasFile'] and not replace:
        return 'refused: %s (%s) already has a file; ask the user, then replace=True' % (m['title'], m['year'])
    found = sorted((x for x in call('radarr', '/manualimport?filterExistingFiles=false&folder=' + urllib.parse.quote(FINISHED + '/' + t['name']), timeout=900)
                    if not re.search(r'(?i)\bsample\b', x['path'].rsplit('/', 1)[-1])), key=lambda x: -x['size'])
    if not found:
        return 'Radarr sees no video in it'
    if len(found) > 1 and found[1]['size'] > found[0]['size'] / 3:
        return out({'refused': 'more than one large video, so the movie is unclear', 'files': ['%s, %.1f GB' % (x['path'], x['size'] / 1e9) for x in found[:10]]})
    f = found[0]
    if [x['name'] for x in f.get('languages') or []] == ['Unknown'] and m.get('originalLanguage'):
        f['languages'] = [m['originalLanguage']]
    root = max((x for x in call('radarr', '/rootfolder') if m['path'].startswith(x['path'])), key=lambda x: len(x['path']))
    plan = {'file': f['path'], 'as': '%s (%s), id %d' % (m['title'], m['year'], m['id']), 'gb': round(f['size'] / 1e9, 2), 'quality': f['quality']['quality']['name'],
            'languages': [x['name'] for x in f.get('languages') or []], 'replaces_existing': m['hasFile'], 'free_gb': round(root['freeSpace'] / 1e9),
            'radarr_reads_it_as': (f.get('movie') or {}).get('title') or 'nothing', 'left_out': len(found) - 1}
    if (root['freeSpace'] - f['size']) / 1e9 < MIN_FREE_GB:
        return out({'refused': 'would leave under %g GB free' % MIN_FREE_GB, 'plan': plan})
    if not confirm:
        return out({'plan': plan, 'note': 'nothing done; call again with confirm=True'})
    item = {'path': f['path'], 'folderName': f.get('folderName'), 'movieId': m['id'], 'quality': f['quality'], 'languages': f['languages'],
            'releaseGroup': f.get('releaseGroup') or '', 'indexerFlags': f.get('indexerFlags', 0)}
    if torrent_hash and cleanup_safe(t) and any((x.get('downloadId') or '').lower() == torrent_hash.lower() for x in queue_of('radarr')):
        item['downloadId'] = torrent_hash.upper()  # so the queue entry clears too
    c = call('radarr', '/command', {'name': 'ManualImport', 'importMode': 'copy', 'files': [item]})
    return out({'started': c['id'], 'plan': plan, 'note': 'follow with import_status'})


@tool()
def import_pack(torrent_hash: str, series: str, seasons: list[int] | None = None, replace: bool = False, subtitles: bool = False,
                confirm: bool = False, remap: dict[str, str] | None = None) -> str:
    """Import a finished TV torrent Sonarr did not import itself (complete-series packs and the like), by the SxxEyy in each file name;
    double episodes handled. Always copies, never moves, so the torrent keeps seeding. Without confirm: the plan only. series: title or
    Sonarr id. seasons: only these. Episodes that already have a file are left alone unless replace=True (ask the user; look at
    `show_files` first). subtitles=True: also the pack's separate .srt files; Sonarr's 'Import Extra Files' setting is turned on
    for the import and put back when it ends. remap: files named one episode that Sonarr numbers differently, e.g.
    {"S05E01": "S00E04"} for a finale Sonarr keeps as a special, or "S02E01": "S01E14" for a show Sonarr keeps as one season (seasons then filters by the new number). Runs in the background:
    follow it with `import_status`, then check with `show_files`."""
    to_key = lambda x: tuple(int(n) for n in re.fullmatch(r'(?i)s(\d+)e(\d+)', x.strip()).groups())
    try: moved = {to_key(a): to_key(b) for a, b in (remap or {}).items()}
    except AttributeError: return 'nothing done: remap is like {"S05E01": "S00E04"}'
    t = torrent_data(torrent_hash)
    if t['progress'] < 100 or t['save_path'].rstrip('/') != FINISHED:
        return 'not ready: %.1f%% done, in %s (needs 100%% and %s; see deluge_to_finished)' % (t['progress'], t['save_path'], FINISHED)
    s = one_series(series)
    eps = {(e['seasonNumber'], e['episodeNumber']): e for e in call('sonarr', '/episode?seriesId=%d' % s['id'])}
    found = call('sonarr', '/manualimport?filterExistingFiles=false&folder=' + urllib.parse.quote(FINISHED + '/' + t['name']), timeout=900)
    files, skipped, problems, taken, size = [], [], [], {}, 0
    for r in sorted(found, key=lambda r: (-len(ep_keys(r['path'].rsplit('/', 1)[-1])), r['path'])):
        name = r['path'].rsplit('/', 1)[-1]
        if re.search(r'(?i)\bsample\b', name):
            continue
        ks = [moved.get(k, k) for k in ep_keys(name)]
        if seasons and ks and ks[0][0] not in seasons:
            continue
        if not ks or any(k not in eps for k in ks):
            problems.append('%s: %s' % (name, 'no SxxEyy in the name' if not ks else 'no such episode in Sonarr'))
            continue
        if r.get('series') and r['series']['id'] != s['id']:
            problems.append('%s: Sonarr reads this as %s' % (name, r['series']['title']))
            continue
        if any(k in taken for k in ks):
            problems.append('%s: same episode as %s' % (name, next(taken[k] for k in ks if k in taken)))
            continue
        if not replace and any(eps[k]['hasFile'] for k in ks):
            skipped.append(name)
            continue
        taken.update({k: name for k in ks})
        size += r['size']
        files.append({'path': r['path'], 'folderName': r.get('folderName'), 'seriesId': s['id'], 'episodeIds': [eps[k]['id'] for k in ks],
                      'quality': r['quality'], 'languages': r['languages'], 'releaseGroup': r.get('releaseGroup') or '', 'indexerFlags': r.get('indexerFlags', 0),
                      'releaseType': 'multiEpisode' if len(ks) > 1 else 'singleEpisode'})
    root = max((x for x in call('sonarr', '/rootfolder') if s['path'].startswith(x['path'])), key=lambda x: len(x['path']))
    free = root['freeSpace'] / 1e9
    per: dict[int, int] = {}
    for k in taken:
        per[k[0]] = per.get(k[0], 0) + 1
    quality: dict[str, int] = {}
    for f in files:
        q = f['quality']['quality']['name']
        quality[q] = quality.get(q, 0) + 1
    plan = {'show': '%s (id %d)' % (s['title'], s['id']), 'files': len(files), 'episodes_by_season': per, 'quality': quality,
            'doubles': sorted({taken[k] for k in taken if list(taken.values()).count(taken[k]) > 1}), 'gb': round(size / 1e9, 1),
            'free_gb': round(free), 'replaces_existing': sum(eps[k]['hasFile'] for k in taken), 'skipped_already_have': len(skipped), 'problems': problems,
            'still_missing_after': sorted('S%02dE%02d' % k for k, e in eps.items() if k[0] and not e['hasFile'] and k not in taken and (not seasons or k[0] in seasons))[:60]}
    if free - size / 1e9 < MIN_FREE_GB:
        return out({'refused': 'would leave under %g GB free' % MIN_FREE_GB, 'plan': plan})
    if not files:
        return out({'nothing_to_import': plan})
    if not confirm:
        return out({'plan': plan, 'note': 'nothing done; call again with confirm=True'})
    # tell Sonarr which download this was, so the queue entry clears too; not when part of the pack is left out
    if not (seasons or skipped or problems) and cleanup_safe(t) and any((x.get('downloadId') or '').lower() == torrent_hash.lower() for x in queue_of('sonarr')):
        for f in files:
            f['downloadId'] = torrent_hash.upper()
    extras = extras_on() if subtitles else False
    try:
        c = call('sonarr', '/command', {'name': 'ManualImport', 'importMode': 'copy', 'files': files})
    except Exception:
        if extras:
            threading.Thread(target=extras_back, args=(0,), daemon=True).start()
        raise
    if extras:
        save_extras({**json.load(open(EXTRAS)), 'command': c['id']})
        threading.Thread(target=extras_back, args=(c['id'],), daemon=True).start()
    return out({'started': c['id'], 'plan': plan, 'note': 'follow with import_status' + ('; the subtitle setting goes back off when it ends' if extras else '')})


ROUTINE = ('RefreshMonitoredDownloads', 'ProcessMonitoredDownloads')  # run every minute; shown only while running


@tool()
def import_status(app: str = 'all', command_id: int = 0) -> str:
    """What Sonarr, Radarr and Lidarr are working on now and just finished: imports, searches, rescans, with progress messages and
    errors. command_id: only that one."""
    res = {}
    for a in apps_of(app):
        cs = call(a, '/command')
        cs = [c for c in cs if c['id'] == command_id] if command_id else [c for c in cs if c['status'] in ('queued', 'started') or c.get('trigger') == 'manual' and c['name'] not in ROUTINE]
        res[a] = [{'id': c['id'], 'job': c.get('commandName') or c['name'], 'status': c['status'], 'result': c.get('result'), 'message': c.get('message'),
                   'started': c.get('started'), 'ended': c.get('ended'), 'error': (c.get('exception') or '')[:300] or None} for c in cs]
    return out(res)


CREDITLESS = re.compile(r'\bNC ?(OP|ED)\d*\b', re.I)   # creditless openings and endings, which no app imports


def unmatched(videos: list[dict], sizes: list[int]) -> list[str]:
    """The videos with no library file of exactly their size; each library file answers for one video only."""
    left, lone = list(sizes), []
    for f in videos:
        if f['size'] and f['size'] in left:
            left.remove(f['size'])
        else:
            lone.append(f['path'])
    return lone


def never_started(h: str) -> bool:
    """Whether Deluge has no data at all for this torrent. A figure that is missing or odd counts as having some."""
    x = deluge_rpc(('core.get_torrent_status', h, ['total_done', 'all_time_download', 'progress', 'state']))[0]
    zero = lambda v: isinstance(v, (int, float)) and not isinstance(v, bool) and v == 0
    return x.get('state') in ('Downloading', 'Paused', 'Queued') and all(zero(x.get(k)) for k in ('total_done', 'all_time_download', 'progress'))


def drop_torrent(h: str, name: str) -> str:
    deluge_rpc(('core.remove_torrent', h, True))
    time.sleep(3)
    gone = h not in deluge_rpc(('core.get_torrents_status', {}, ['name']))[0]
    return ('removed ' if gone else 'STILL IN DELUGE: ') + name


RISKY = re.compile(r'\.(zip|zipx|7z|exe|scr|lnk|bat|cmd|msi|vbs|ps1|com|jar|apk)$', re.I)   # .rar is left out: real scene releases use it
VIDEO_FILE = re.compile(r'\.(mkv|mp4|avi|m4v|ts|m2ts|wmv|mov)$', re.I)


def fake_files(files: list[dict]) -> str:
    """Why a download's file list looks fake, or ''. files: [{path, size}]."""
    total = sum(f['size'] for f in files) or 1
    risky = [f for f in files if RISKY.search(f['path'])]
    if not risky:
        return ''
    names = ', '.join(sorted({f['path'].rsplit('/', 1)[-1] for f in risky})[:3])
    if any(not re.search(r'\.(zip|7z)$', f['path'], re.I) for f in risky):
        return 'holds a program: ' + names
    # a real release may carry a small zip of subtitles or artwork beside its video
    video = max((f['size'] for f in files if VIDEO_FILE.search(f['path'])), default=0)
    return '' if video > total / 2 else 'an archive in place of the video: ' + names


def minutes(run: str | None) -> float:
    """'1:02:30' or '5:27' in minutes."""
    try:
        return sum(int(x) * 60 ** i for i, x in enumerate(reversed((run or '').split(':')))) / 60
    except ValueError:
        return 0


@tool()
def fakes(days: int = 14) -> str:
    """Downloads that look fake. queue: what is downloading or stuck now whose files are a program, or an archive in place of the
    video. imported: episodes and movies imported in the last `days` days that run under half their listed length, so a wrong or
    junk video may be sitting in the library. Read only; ask the user before removing any."""
    res: dict[str, list] = {'queue': [], 'imported': []}
    seen: set[str] = set()
    for app in [a for a in ('sonarr', 'radarr') if a in APPS]:
        for q in queue_of(app):
            h = (q.get('downloadId') or '').lower()
            if not h or h in seen or q.get('protocol') != 'torrent':
                continue
            seen.add(h)
            why = fake_files((deluge_rpc(('core.get_torrent_status', h, ['files']))[0] or {}).get('files') or [])
            if why:
                res['queue'].append({'app': app, 'queue_id': q['id'], 'title': q['title'], 'indexer': q.get('indexer'), 'problem': why})
        since = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(time.time() - days * 86400))
        key, path = ('episodeId', '/episode/%d') if app == 'sonarr' else ('movieId', '/movie/%d')
        for i in sorted({r[key] for r in call(app, '/history/since?date=%s&eventType=downloadFolderImported' % since) if r.get(key)}):
            try:
                x = call(app, path % i)
            except RuntimeError as e:
                if '404' in str(e):
                    continue     # removed from the app since
                raise
            f = x.get('episodeFile') or x.get('movieFile')
            if not x.get('hasFile') or not f:
                continue
            want, run = x.get('runtime') or (x.get('series') or {}).get('runtime') or 0, (f.get('mediaInfo') or {}).get('runTime')
            if run and want and minutes(run) < want / 2:
                name = '%s S%02dE%02d' % ((x.get('series') or {}).get('title'), x['seasonNumber'], x['episodeNumber']) if app == 'sonarr' else x['title']
                res['imported'].append({'app': app, 'id': i, 'title': name, 'runs': run, 'listed_minutes': want, 'file': f.get('relativePath')})
    return out(res)


@tool()
def deluge_remove(torrent_hash: str, confirm: bool = False, sonarr_id: int = 0, radarr_id: int = 0) -> str:
    """Remove one torrent and its download copy from Deluge; library files stay. Refuses, with no override, when the
    seeding rule protects it, and when no app's history shows that it was imported (unless it never downloaded anything). Without confirm it only reports. Ask the user first.
    sonarr_id / radarr_id: for one imported without a record: the show or movie it went to. Every video in the torrent must then
    match a different library file of that title to the byte."""
    h = torrent_hash.lower()
    t = torrent_data(h)
    why = seed_protection(t)
    if why:
        return out({'refused': why, 'torrent': t['name']})
    done = [a for a in APPS if any((x.get('downloadId') or '').lower() == h and 'mported' in x.get('eventType', '')
                                   for x in call(a, '/history?pageSize=200&downloadId=' + h.upper())['records'])]
    if not done and never_started(h):
        if not confirm:
            return out({'would_remove': t['name'], 'gb': 0, 'why': 'it never downloaded anything', 'note': 'call again with confirm=True'})
        return drop_torrent(h, t['name'])
    if not done and not (sonarr_id or radarr_id):
        return out({'refused': 'no app has a record of importing it, so this could be the only copy', 'torrent': t['name'],
                    'note': 'if it was imported by hand, give sonarr_id or radarr_id to compare its files with the library'})
    videos = [f for f in deluge_rpc(('core.get_torrent_status', h, ['files']))[0].get('files') or []
              if re.search(r'(?i)\.(mkv|mp4|avi|m4v|ts|wmv|mov)$', f['path']) and not is_sample(f['path'], f['size'])]
    if not done:
        have = [f['size'] for f in (call('sonarr', '/episodefile?seriesId=%d' % sonarr_id) if sonarr_id else [call('radarr', '/movie/%d' % radarr_id).get('movieFile') or {'size': 0}])]
        clips = [f['path'].rsplit('/', 1)[-1] for f in videos if CREDITLESS.search(f['path'].rsplit('/', 1)[-1])]
        videos = [f for f in videos if f['path'].rsplit('/', 1)[-1] not in clips]
        lone = unmatched(videos, have)
        if lone or not videos:
            return out({'refused': '%d of its %d videos are not in the library at the same size, so this could be the only copy' % (len(lone), len(videos)),
                        'not_in_library': lone[:10], 'torrent': t['name']})
        done = ['sonarr' if sonarr_id else 'radarr']
        videos = []   # each one is accounted for: the count from history below does not apply
    else:
        clips = []
    took = {(x.get('data') or {}).get('droppedPath') or x.get('id') for a in done for x in call(a, '/history?pageSize=1000&downloadId=' + h.upper())['records']
            if 'mported' in x.get('eventType', '')}
    if len(videos) > 1 and len(took) < len(videos):
        return out({'refused': 'only %d of its %d video files were imported, so the rest could be the only copy' % (len(took), len(videos)), 'torrent': t['name']})
    if not confirm:
        return out({'would_remove': t['name'], 'gb': round(t['total_size'] / 1e9, 2), 'imported_by': done, **({'creditless_clips_deleted_too': clips} if clips else {}), 'note': 'call again with confirm=True'})
    why = seed_protection(torrent_data(h))
    if why:
        return out({'refused': why, 'torrent': t['name']})
    return drop_torrent(h, t['name'])


@tool()
def unwatched(kind: str = 'movies', min_gb: float = 0, older_than_days: int = 30, limit: int = 40) -> str:
    """Movies or shows nobody on the Plex server has ever played (the owner and friends), biggest first, with the app id for
    remove_title. kind: movies or shows. Plays from before Plex's history began do not count, so ask before deleting."""
    if kind not in ('movies', 'shows'):
        return 'kind must be movies or shows'
    hist = plex('/status/sessions/history/all?X-Plex-Container-Start=0&X-Plex-Container-Size=100000').get('Metadata', [])
    seen = {str(x.get(f) or '').rsplit('/', 1)[-1] for x in hist for f in ('ratingKey', 'key', 'grandparentKey', 'grandparentRatingKey')}
    movies = kind == 'movies'
    app = 'radarr' if movies else 'sonarr'
    items = plex('/library/sections/%s/all?type=%d&includeGuids=1' % ((section('movie'), 1) if movies else (section('show'), 2))).get('Metadata', [])
    own = {str(x.get('tmdbId' if movies else 'tvdbId')): x for x in call(app, '/movie' if movies else '/series')}
    rows = []
    for m in items:
        if m['ratingKey'] in seen or m.get('viewCount') or m.get('viewedLeafCount') or time.time() - m.get('addedAt', 0) < older_than_days * 86400:
            continue
        a = own.get(guids(m).get('tmdb' if movies else 'tvdb', ''))
        size = sum(p.get('size', 0) for d in m.get('Media', []) for p in d['Part']) if movies else ((a or {}).get('statistics') or {}).get('sizeOnDisk')
        gb = round(size / 1e9, 1) if size is not None else None
        if (gb or 0) >= min_gb:
            rows.append({'title': m['title'], 'year': m.get('year'), 'gb': gb, 'rating': m.get('audienceRating') or m.get('rating'),
                         'added': time.strftime('%Y-%m-%d', time.localtime(m.get('addedAt', 0))), app + '_id': a['id'] if a else None})
    rows.sort(key=lambda r: -(r['gb'] or 0))
    return out({'never_played': len(rows), 'total_gb': round(sum(r['gb'] or 0 for r in rows)), 'items': rows[:limit]})


@tool()
def directors(min_films: int = 3, name: str = '') -> str:
    """Who directed the films on the user's Radarr list, most films first, with what the owner has watched: for finding the directors
    they like. Counts films whose file is gone too. name: only directors with this in their name, however few films they have."""
    from concurrent.futures import ThreadPoolExecutor
    movies = call('radarr', '/movie')
    hist = plex('/status/sessions/history/all?X-Plex-Container-Start=0&X-Plex-Container-Size=100000').get('Metadata', [])
    # the owner is account 1; titles too, since a film that was deleted has lost its Plex id
    mine = [h for h in hist if h.get('type') == 'movie' and h.get('accountID') == 1]
    keys, titles = {str(h.get('ratingKey')) for h in mine}, {norm(h.get('title') or '') for h in mine}
    watched = {guids(m).get('tmdb') for m in plex('/library/sections/%s/all?type=1&includeGuids=1' % section('movie')).get('Metadata', [])
               if m.get('viewCount') or m['ratingKey'] in keys}
    with ThreadPoolExecutor(8) as pool:
        credits = list(pool.map(lambda m: call('radarr', '/credit?movieId=%d' % m['id']), movies))
    people: dict[int, dict] = {}
    for m, crew in zip(movies, credits):
        for pid, who in {c['personTmdbId']: c['personName'] for c in crew if c.get('job') == 'Director'}.items():
            seen = str(m.get('tmdbId')) in watched or (not m.get('hasFile') and norm(m['title']) in titles)
            people.setdefault(pid, {'director': who, 'films': []})['films'].append((m.get('year') or 0, m['title'], seen, bool(m.get('hasFile'))))
    rows = []
    for d in people.values():
        if norm(name) in norm(d['director']) if name else len(d['films']) >= min_films:
            films = sorted(d['films'])
            rows.append({'director': d['director'], 'films': len(films), 'watched': sum(f[2] for f in films), 'titles': [
                '%s (%s)%s%s' % (t, y, ', watched' if w else '', '' if f else ', no file') for y, t, w, f in films]})
    rows.sort(key=lambda r: (-r['films'], -r['watched'], r['director']))
    return out({'movies': len(movies), 'without_a_director': sum(not any(c.get('job') == 'Director' for c in x) for x in credits), 'directors': rows})


LANGS = {'English': 'eng', 'Japanese': 'jpn jap', 'Chinese': 'chi zho yue cmn', 'Korean': 'kor', 'French': 'fre fra', 'German': 'ger deu', 'Spanish': 'spa',
         'Italian': 'ita', 'Portuguese': 'por', 'Russian': 'rus', 'Swedish': 'swe', 'Danish': 'dan', 'Norwegian': 'nor nob', 'Thai': 'tha tai',
         'Hindi': 'hin', 'Polish': 'pol', 'Dutch': 'dut nld', 'Turkish': 'tur', 'Finnish': 'fin', 'Arabic': 'ara', 'Persian': 'per fas',
         'Vietnamese': 'vie', 'Indonesian': 'ind', 'Hebrew': 'heb', 'Czech': 'cze ces', 'Hungarian': 'hun', 'Greek': 'gre ell'}


# films whose listed original language is not the one mostly spoken in them, by TMDb id
SPOKEN = {110415: 'English'}   # Snowpiercer: a Korean production, filmed mostly in English


def spoken(movie: dict) -> str:
    return SPOKEN.get(movie.get('tmdbId') or 0) or (movie.get('originalLanguage') or {}).get('name', '')


def code_of(stream: dict) -> str:
    """A Plex stream's language code. Plex leaves it empty for a label it does not know ('jap'), which is then in the tag."""
    return stream.get('languageCode') or stream.get('languageTag') or ''


def language_problem(original: str, info: dict, subs: list[str] | None = None) -> str:
    """Against the user's rule: original-language audio, with English subtitles when that isn't English."""
    want = set(LANGS.get(original, '').split())
    audio = set(filter(None, (info.get('audioLanguages') or '').split('/')))
    if not want or not audio - {'und', 'unk'}:
        return ''
    if not audio & want:
        return 'no %s audio (has %s)' % (original, '/'.join(sorted(audio)))
    if original != 'English' and 'eng' not in (info.get('subtitles') or '').split('/') and not any(x.startswith('eng') for x in subs or []):
        return '%s audio, %s' % (original, 'only unlabelled subtitles' if any(x.startswith('unl') for x in subs or []) else 'no English subtitles found')
    return ''


@tool()
def language_check(app: str = 'all') -> str:
    """Files that break the user's rule of native-language audio with English subtitles: dubbed only, or foreign audio with no
    English subtitles in the file or beside it. app: radarr, sonarr or all. Unlabelled audio is not judged, and burned-in subtitles
    cannot be seen, so check with the user before replacing."""
    res: dict[str, list] = {}
    if app in ('radarr', 'all'):
        res['movies'] = []
        px = {guids(x).get('tmdb'): x for x in plex('/library/sections/%s/all?includeGuids=1' % section('movie')).get('Metadata', [])}
        for m in call('radarr', '/movie'):
            lang, info = spoken(m), (m.get('movieFile') or {}).get('mediaInfo') or {}
            if not m['hasFile'] or not language_problem(lang, info):
                continue
            at = px.get(str(m['tmdbId']))
            subs = plex_subs([at])[at['ratingKey']] if at else []
            why = language_problem(lang, info, subs)
            if why:
                res['movies'].append({'radarr_id': m['id'], 'title': m['title'], 'year': m['year'], 'problem': why})
    if app in ('sonarr', 'all'):
        res['shows'] = []
        for s in call('sonarr', '/series'):
            lang = (s.get('originalLanguage') or {}).get('name', '')
            if not (s.get('statistics') or {}).get('episodeFileCount'):
                continue
            fs = call('sonarr', '/episodefile?seriesId=%d' % s['id'])
            if not any(language_problem(lang, f.get('mediaInfo') or {}) for f in fs):
                continue
            seen = plex_episode_subs(s['tvdbId'], None, s['title'], s['year'])
            subs = {e['episodeFileId']: seen.get((e['seasonNumber'], e['episodeNumber']), []) for e in call('sonarr', '/episode?seriesId=%d' % s['id']) if e['hasFile']}
            count: dict[str, int] = {}
            for f in fs:
                why = language_problem(lang, f.get('mediaInfo') or {}, subs.get(f['id']))
                if why:
                    k = 'S%02d: %s' % (f['seasonNumber'], why)
                    count[k] = count.get(k, 0) + 1
            if count:
                res['shows'].append({'sonarr_id': s['id'], 'title': s['title'], 'files': len(fs), 'problems': count})
    return out(res)


def stream_name(x: dict) -> str:
    return ' '.join(str(v) for v in (x.get('extendedDisplayTitle') or x.get('displayTitle') or '', x.get('title') or '') if v)


def best_tracks(streams: list[dict], codes: set[str]) -> tuple[dict | None, dict | None]:
    """(audio in one of these languages, full English subtitles): commentary is never picked, nor are subtitles for signs only."""
    audio = [x for x in streams if x['streamType'] == 2 and code_of(x) in codes and 'comment' not in stream_name(x).lower()]
    subs = [x for x in streams if x['streamType'] == 3 and x.get('languageCode') == 'eng' and not x.get('forced')
            and not re.search(r'\b(signs?|songs?|forced|comment\w*)\b', stream_name(x), re.I)]
    audio.sort(key=lambda x: (-(x.get('channels') or 0), x.get('index') or 0))
    subs.sort(key=lambda x: (bool(x.get('hearingImpaired')) or 'sdh' in stream_name(x).lower() or 'dub' in stream_name(x).lower(), bool(x.get('key')), x.get('index') or 0))
    return (audio or [None])[0], (subs or [None])[0]


@tool()
def plex_tracks(language: str = 'Japanese', plex_id: int = 0, confirm: bool = False) -> str:
    """Which audio and subtitles Plex will play for the server owner, for movies made in this language (or one, by plex_id): lists those
    that would not play original audio with English subtitles though the file has them ('fixable'), and those whose file lacks one ('lacking').
    confirm=True picks the right tracks for the fixable ones. That sets the owner's choice only; no file changes."""
    codes = set(LANGS.get(language, '').split())
    if not codes:
        raise ValueError('language must be one of ' + ', '.join(sorted(LANGS)))
    px = {guids(x).get('tmdb'): x['ratingKey'] for x in plex('/library/sections/%s/all?includeGuids=1' % section('movie')).get('Metadata', [])}
    keys = [str(plex_id)] if plex_id else [px[str(m['tmdbId'])] for m in call('radarr', '/movie')
                                           if spoken(m) == language and str(m['tmdbId']) in px]
    fixable, lacking, fine = [], [], 0
    for i in range(0, len(keys), 50):
        for m in plex('/library/metadata/' + ','.join(keys[i:i + 50])).get('Metadata', []):
            for part in (q for d in m.get('Media', []) for q in d['Part']):
                st = part.get('Stream', [])
                a, sub = best_tracks(st, codes)
                on = {k: next((x for x in st if x['streamType'] == k and x.get('selected')), None) for k in (2, 3)}
                row = {'plex_id': m['ratingKey'], 'title': '%s (%s)' % (m['title'], m.get('year')),
                       'plays': '%s, subtitles %s' % (stream_name(on[2]) if on[2] else 'no audio picked', stream_name(on[3]) if on[3] else 'off')}
                if not a or not sub:
                    lacking.append({**row, 'lacks': ' and '.join(x for x in ('' if a else language + ' audio', '' if sub else 'English subtitles') if x),
                                    'audio': [stream_name(x) for x in st if x['streamType'] == 2], 'subtitles': [stream_name(x) for x in st if x['streamType'] == 3][:8]})
                want = {'audioStreamID': a and code_of(on[2] or {}) not in codes and a['id'],
                        'subtitleStreamID': sub and (a or (on[2] or {}).get('languageCode') != 'eng') and (on[3] or {}).get('languageCode') != 'eng' and sub['id']}
                want = {k: v for k, v in want.items() if v}
                if not want:
                    fine += bool(a and sub)
                    continue
                row['would_play'] = '%s, subtitles %s' % (stream_name(a or on[2] or {}), stream_name(sub or on[3] or {}) or 'off')
                if confirm:
                    plex('/library/parts/%s?%s&allParts=1' % (part['id'], urllib.parse.urlencode(want)), 'PUT')
                    now = {x['id'] for q in plex('/library/metadata/%s' % m['ratingKey'])['Metadata'][0]['Media'] for z in q['Part'] for x in z.get('Stream', []) if x.get('selected')}
                    row['set'] = 'done' if set(want.values()) <= now else 'NOT CONFIRMED'
                fixable.append(row)
    return out({'right_already': fine, 'fixed' if confirm else 'fixable': fixable, 'lacking': lacking})


def subtitle_search(key: Any, language: str) -> list[dict]:
    """Subtitles Plex's own search offers for a movie or episode, best first."""
    found = [x for x in (plex('/library/metadata/%s/subtitles?language=%s' % (key, urllib.parse.quote(language))) or {}).get('Stream', []) if x.get('key')]
    return sorted(found, key=lambda x: (not x.get('perfectMatch'), -float(x.get('score') or 0)))


def season_subtitles(show: dict, season: int, language: str, confirm: bool) -> str:
    """One normal subtitle for every episode of a season without any in this language; only where the subtitle names that very episode."""
    eps = [e for e in plex('/library/metadata/%s/allLeaves' % show['ratingKey']).get('Metadata', []) if e.get('parentIndex') == season]
    if not eps:
        return 'Plex has no season %d of %s' % (season, show['title'])
    code = {'en': 'eng'}.get(language, language)
    lacks = lambda: {k for k, v in plex_subs(eps).items() if not any(x.startswith(code) for x in v)}
    todo, plan, none = lacks(), {}, []
    for e in eps:
        if e['ratingKey'] not in todo:
            continue
        here = (season, e['index'])
        fit = [x for x in subtitle_search(e['ratingKey'], language) if not x.get('forced') and not x.get('hearingImpaired') and here in ep_keys(x.get('title') or x.get('displayTitle') or '')]
        if fit:
            plan[e['ratingKey']] = (e, fit[0])
        else:
            none.append('E%02d' % e['index'])
    res = {'show': show['title'], 'season': season, 'have_already': len(eps) - len(todo), 'found': {'E%02d' % e['index']: x.get('title') or x.get('displayTitle') for e, x in plan.values()}, **({'nothing_suitable': none} if none else {})}
    if not confirm or not plan:
        return out({**res, **({'note': 'nothing done; call again with confirm=True'} if plan else {})})
    failed = {}
    for k, (e, x) in plan.items():
        try:
            plex('/library/metadata/%s/subtitles?key=%s' % (k, urllib.parse.quote(x['key'], safe='')), 'PUT')
        except Exception as err:  # noqa: BLE001 - one refusal must not stop the rest
            failed['E%02d' % e['index']] = str(err)[:120]
    for _ in range(10):
        time.sleep(3)
        left = lacks() & set(plan)
        if len(left) <= len(failed):
            break
    res['added'] = len(plan) - len(left)
    return out({**res, **({'NOT_added': sorted('E%02d' % plan[k][0]['index'] for k in left)} if left else {}), **({'errors': failed} if failed else {})})


@tool()
def plex_subtitles(plex_id: int, language: str = 'en', pick: int = 0, confirm: bool = False, season: int = -1) -> str:
    """Find subtitles online for one movie or episode through Plex's own search (best match first), and with confirm=True have Plex
    download number `pick` from that list. A show's plex_id with season: one subtitle for each episode of it that has none in that language
    (plan first). For titles with no English subtitles."""
    p = '/library/metadata/%d' % plex_id
    m = plex(p)['Metadata'][0]
    if m['type'] == 'show' and season >= 0:
        return season_subtitles(m, season, language, confirm)
    have = lambda x: [s.get('extendedDisplayTitle') or s.get('displayTitle') for d in x.get('Media', []) for q in d['Part'] for s in q.get('Stream', []) if s['streamType'] == 3]
    name = ' '.join(str(x) for x in (m.get('grandparentTitle'), m['title']) if x)
    if m['type'] not in ('movie', 'episode'):
        return 'give the plex_id of a movie or a single episode (or a show, with season), not a %s' % m['type']
    found = subtitle_search(plex_id, language)
    rows = [{'pick': i, 'title': x.get('title') or x.get('displayTitle'), 'score': x.get('score'), 'perfect_match': bool(x.get('perfectMatch')),
             'sdh': bool(x.get('hearingImpaired')), 'from': x.get('providerTitle')} for i, x in enumerate(found[:12])]
    if not confirm:
        return out({'item': name, 'has_now': have(m), 'found': rows})
    if not 0 <= pick < len(found):
        return out({'nothing_done': 'no subtitle number %d' % pick, 'found': rows})
    plex('%s/subtitles?key=%s' % (p, urllib.parse.quote(found[pick]['key'], safe='')), 'PUT')
    for _ in range(6):
        time.sleep(3)
        now = have(plex(p)['Metadata'][0])
        if len(now) > len(have(m)):
            return out({'item': name, 'added': rows[pick] if pick < len(rows) else pick, 'has_now': now})
    return out({'item': name, 'NOT CONFIRMED': 'Plex took the request but shows no new subtitles yet', 'has_now': now})


@tool()
def upcoming(days: int = 14, back: int = 0) -> str:
    """Episodes and movie releases due in the next `days` days for what is monitored, with whether each is already here.
    back: also look this many days into the past, to see what aired and did not arrive."""
    iso = lambda d: time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(time.time() + d * 86400))
    span = 'start=%s&end=%s&unmonitored=false' % (iso(-back), iso(days))
    when = lambda z: time.strftime('%a %Y-%m-%d %H:%M', time.localtime(calendar.timegm(time.strptime(z[:19], '%Y-%m-%dT%H:%M:%S')))) if z else None
    tv = [{'when': when(e.get('airDateUtc')), 'show': (e.get('series') or {}).get('title'), 'episode': 'S%02dE%02d %s' % (e['seasonNumber'], e['episodeNumber'], e['title']),
           'here': e['hasFile']} for e in call('sonarr', '/calendar?includeSeries=true&' + span)]
    mv = [{'title': '%s (%s)' % (m['title'], m['year']), 'cinema': (m.get('inCinemas') or '')[:10], 'digital': (m.get('digitalRelease') or '')[:10],
           'disc': (m.get('physicalRelease') or '')[:10], 'here': m['hasFile']} for m in call('radarr', '/calendar?' + span)]
    return out({'episodes': tv, 'movies': mv})


@tool(REQUESTS_DB)
def bot_requests(limit: int = 20) -> str:
    """What friends have asked the Discord bot for (/movie and /show), newest first: who, title, season, status and note. Read only."""
    d = sqlite3.connect('file:%s?mode=ro' % REQUESTS_DB, uri=True, timeout=30)
    try:
        rows = d.execute('SELECT id, name, title, year, season, status, at, note, auto FROM requests ORDER BY id DESC LIMIT ?', (limit,)).fetchall()
    finally:
        d.close()
    return out([{'id': r[0], 'by': r[1], 'title': '%s (%s)%s' % (r[2], r[3], ', season %d' % r[4] if r[4] else ''), 'status': r[5],
                 'at': time.strftime('%Y-%m-%d %H:%M', time.localtime(r[6])), 'note': r[7], 'approved': 'automatically' if r[8] else 'by hand or pending'} for r in rows])


@tool()
def delete_files(app: str, item_id: int, seasons: list[int] | None = None, episodes: list[int] | None = None, confirm: bool = False) -> str:
    """Delete part of something WITH ITS FILES, and unmonitor it so it is not downloaded again. Permanent unless the app has a recycle bin.
    sonarr: series id with whole seasons, or one season plus episode numbers. lidarr: an album id. (A whole title: remove_title.)
    Without confirm it lists what would go: show that to the user first. Torrents are not touched."""
    if app == 'sonarr':
        if not seasons or episodes and len(seasons) != 1:
            return 'sonarr needs seasons=[...], or one season with episodes=[...]'
        s = call('sonarr', '/series/%d' % item_id)
        every = call('sonarr', '/episode?seriesId=%d' % item_id)
        mine = [e for e in every if e['seasonNumber'] in seasons and (not episodes or e['episodeNumber'] in episodes)]
        absent = sorted(set(episodes or seasons) - {e['episodeNumber'] if episodes else e['seasonNumber'] for e in mine})
        if absent:
            return 'nothing deleted: %s has no %s %s' % (s['title'], 'episode' if episodes else 'season', absent)
        fids = {e['episodeFileId'] for e in mine if e['hasFile']}
        ids = {e['id'] for e in mine}
        shared = sorted('S%02dE%02d' % (e['seasonNumber'], e['episodeNumber']) for e in every if e['hasFile'] and e['episodeFileId'] in fids and e['id'] not in ids)
        if shared:
            return 'nothing deleted: the same files also hold %s; include those too' % ', '.join(shared)
        files = [f for f in call('sonarr', '/episodefile?seriesId=%d' % item_id) if f['id'] in fids]
        title, where, busy = s['title'], '/episodefile', [q['title'] for q in queue_of('sonarr') if q.get('episodeId') in ids]
        what: dict[str, Any] = {'seasons': seasons, 'episodes': len(mine), 'shows_left_with_files': len({e['episodeFileId'] for e in every if e['hasFile']} - fids)}
    elif app == 'lidarr':
        if seasons or episodes:
            return 'lidarr takes an album id only'
        a = call('lidarr', '/album/%d' % item_id)
        files = call('lidarr', '/trackfile?albumId=%d' % item_id)
        title, where, what = '%s - %s' % (a['artist']['artistName'], a['title']), '/trackfile', {'tracks': len(files)}
        busy = [q['title'] for q in queue_of('lidarr') if q.get('albumId') == item_id]
    else:
        return 'app must be sonarr or lidarr; for a movie use remove_title'
    what['files_left'] = what.pop('shows_left_with_files', None)
    plan = {'title': title, **{k: v for k, v in what.items() if v is not None}, 'files': len(files), 'gb': round(sum(f['size'] for f in files) / 1e9, 2),
            'examples': [f['path'].rsplit('/', 1)[-1] for f in files[:5]], 'then': 'unmonitored, so not downloaded again'}
    if busy:
        plan['still_downloading'] = sorted(set(busy))[:10]
        plan['then'] = 'unmonitored, but the downloads above will still arrive unless removed first (queue_remove)'
    if not confirm:
        return out({'would_delete': plan, 'note': 'permanent; call again with confirm=True'})
    if app == 'lidarr':
        call('lidarr', '/album/monitor', {'albumIds': [item_id], 'monitored': False}, method='PUT')
    elif episodes:
        call('sonarr', '/episode/monitor', {'episodeIds': sorted(ids), 'monitored': False}, method='PUT')
    else:
        set_monitored('sonarr', [item_id], False, seasons=seasons)
    if files:
        call(app, where + '/bulk', {'episodeFileIds' if app == 'sonarr' else 'trackFileIds': [f['id'] for f in files]}, method='DELETE')
    gone = {f['id'] for f in files}
    left = [f for f in call(app, where + ('?seriesId=%d' if app == 'sonarr' else '?albumId=%d') % item_id) if f['id'] in gone]
    plex_rescan(app)
    return out({'deleted' if not left else 'NOT ALL DELETED, %d files left' % len(left): plan, 'plex': 'rescan started'})


@tool()
def blocklist(app: str = 'all', name: str = '', unblock: list[int] | None = None, confirm: bool = False) -> str:
    """Releases the apps refuse to grab again, newest first. name: filter by release or title. unblock=[ids] with one app and
    confirm=True lets those be grabbed again (it does not search)."""
    if unblock:
        if app not in APPS:
            return 'unblock needs one app'
        have = {x['id']: x for x in call(app, '/blocklist?pageSize=1000')['records']}
        if not set(unblock) <= set(have):
            return 'nothing changed: not on the blocklist: %s' % sorted(set(unblock) - set(have))
        names = [have[i]['sourceTitle'] for i in unblock]
        if not confirm:
            return out({'would_unblock': names, 'note': 'call again with confirm=True'})
        for i in unblock:
            call(app, '/blocklist/%d' % i, method='DELETE')
        return out({'unblocked': names})
    res = {}
    for a in apps_of(app):
        rows = []
        for x in call(a, '/blocklist?pageSize=1000&sortKey=date&sortDirection=descending')['records']:
            of = (x.get('series') or x.get('movie') or {}).get('title') or (x.get('artist') or {}).get('artistName') or ''
            if named(name, x['sourceTitle']) or named(name, of):
                rows.append({'id': x['id'], 'date': x['date'][:10], 'for': of, 'release': x['sourceTitle'], 'indexer': x.get('indexer'), 'why': x.get('message')})
        res[a] = rows
    return out(res)


@tool()
def deluge_control(action: str, torrent_hash: str = '', kb_s: int = -1) -> str:
    """Pause or resume one torrent, or limit Deluge's download speed. action: pause, resume (both need torrent_hash), pause_all (every
    torrent the seeding rule does not protect), resume_all (all paused unfinished ones), or limit (kb_s, for downloads only so ratio is not hurt; -1 = no limit). Never pauses a
    protected torrent. Only when the user asked."""
    if action == 'limit':
        if kb_s == 0 or kb_s < -1:
            return 'kb_s must be over 0, or -1 for no limit'
        old = deluge_rpc(('core.get_config_values', ['max_download_speed']))[0]['max_download_speed']
        deluge_rpc(('core.set_config', {'max_download_speed': float(kb_s)}))
        now = deluge_rpc(('core.get_config_values', ['max_download_speed']))[0]['max_download_speed']
        return 'download limit was %g KB/s, is now %g KB/s (-1 = none)' % (old, now)
    if action not in ('pause', 'resume', 'pause_all', 'resume_all'):
        return 'action must be pause, resume, pause_all, resume_all or limit'
    ts = deluge_rpc(('core.get_torrents_status', {}, TORRENT_KEYS))[0]
    kept = []
    if action.endswith('_all'):
        ids = [h for h, t in ts.items() if (t['state'] != 'Paused' if action == 'pause_all' else t['state'] == 'Paused' and t['progress'] < 100)]
    else:
        ids = [torrent_hash.lower()]
        if ids[0] not in ts:
            return 'no such torrent in Deluge'
    if action.startswith('pause'):
        kept = ['%s (%s)' % (ts[h]['name'], seed_protection(ts[h])) for h in ids if seed_protection(ts[h])]
        ids = [h for h in ids if not seed_protection(ts[h])]
    if ids:
        deluge_rpc(('core.%s_torrents' % action.split('_')[0], ids))
        time.sleep(3)
    now = deluge_rpc(('core.get_torrents_status', {}, ['name', 'state']))[0]
    return out({action: ['%s: now %s' % (now[h]['name'], now[h]['state']) for h in ids if h in now] or 'nothing to do',
                **({'left_seeding_by_the_rule': kept} if kept else {})})


@tool()
def changes(limit: int = 30, text: str = '') -> str:
    """The log of everything these tools changed (added, grabbed, deleted, settings), newest first: when, which tool, what was asked, what was sent, the result.
    text: filter."""
    if not os.path.exists(CHANGES):
        return 'nothing changed yet'
    rows: list[Any] = []
    for x in open(CHANGES):
        if text.casefold() in x.casefold():
            try:
                rows.append(json.loads(x))
            except ValueError:
                rows.append('unreadable line: ' + x[:200])
    return out(rows[::-1][:limit])


def same_show(s: dict, p: dict) -> bool:
    """Plex's show is Sonarr's: the same TVDB id, or the same title and year (TVDB has some shows twice)."""
    return guids(p).get('tvdb') == str(s.get('tvdbId')) or norm(s['title']) == norm(p.get('title') or '') != '' and s.get('year') == p.get('year')


def is_sample(path: str, size: float) -> bool:
    """A short clip that comes with a release, not the episode."""
    return size < 3e8 and bool(re.search(r'(?i)/samples?/|[._ -]sample\.\w+$', path))


def in_plex(app: str, path: str) -> str:
    """An app's path as Plex sees it."""
    return unicodedata.normalize('NFC', PLEX_ROOTS[app] + path[len(ROOTS[app]):] if path.startswith(ROOTS[app]) else path)


def plex_files(app: str) -> dict[str, dict]:
    """Every file Plex has in that app's library -> its movie, episode or track."""
    kind, typ = {'radarr': ('movie', 1), 'sonarr': ('show', 4), 'lidarr': ('artist', 10)}[app]
    return {unicodedata.normalize('NFC', p['file']): m for m in plex('/library/sections/%s/all?type=%d&includeGuids=1' % (section(kind), typ)).get('Metadata', [])
            for d in m.get('Media', []) for p in d['Part'] if p.get('file')}


def plex_logs() -> dict[str, str]:
    """Plex's own current log and its reports of converted streams."""
    base, tok = need(PLEX, 'PLEX')
    req = urllib.request.Request(base + '/diagnostics/logs', headers={'X-Plex-Token': tok})
    with urllib.request.urlopen(req, timeout=120) as f:
        z = zipfile.ZipFile(io.BytesIO(f.read()))
    return {n: z.read(n).decode(errors='replace') for n in z.namelist() if re.search(r'Plex Media Server(\.\d)?\.log$|Transcoder Statistics[.\d]*\.log$', n)}


def playback(logs: dict[str, str]) -> list[dict]:
    """Each attempt to play something: what the player reported, and what Plex sent it when it had to convert or repackage."""
    plays: list[dict] = []
    for n in sorted((x for x in logs if 'Statistics' not in x), key=lambda x: -int((re.search(r'\.(\d)\.log$', x) or [0, 0])[1])):  # '.5.log' is the oldest
        for line in logs[n].splitlines():
            if '/:/timeline' not in line or 'Request: [' not in line:
                continue
            q = dict(re.findall(r'[?&](ratingKey|state|time|playQueueItemID)=([^&\s]+)', line))
            if not q.get('ratingKey', '').isdigit() or not q.get('state'):
                continue
            who = (re.search(r'Request: \[([^\s\]]+?)(?::\d+)?[\s\]]', line) or [None, ''])[1]
            who += ' ' + q.get('playQueueItemID', '')  # two players in one home share an address
            p = next((x for x in reversed(plays) if x['who'] == who and x['key'] == q['ratingKey']), None)
            if not p or p['states'][-1] == 'stopped':
                p = {'key': q['ratingKey'], 'who': who, 'at': line[:21], 'states': [], 'reached': 0, 'stalls': set()}
                plays.append(p)
            sec = int(q['time']) // 1000 if q.get('time', '').isdigit() else 0
            if q['state'] == 'buffering' and sec and p['states'] and p['states'][-1] != 'buffering':
                p['stalls'].add(sec)
            p['states'].append(q['state'])
            p['reached'], p['last'] = max(p['reached'], sec), line[:21]
    for n, text in logs.items():
        for rep in re.findall(r'<SessionReport .*?</SessionReport>', text, re.S) if 'Statistics' in n else []:
            a = lambda k: (re.search(r'\b%s="([^"]*)"' % k, rep) or [None, ''])[1]
            key, at = a('key').rsplit('/', 1)[-1], a('startTimestamp')[:21]
            when = lambda x: time.mktime(time.strptime(x, '%b %d, %Y %H:%M:%S'))
            near = [p for p in plays if p['key'] == key and abs(when(p['at']) - when(at)) < 20]
            got = [int(m[1]) for g in re.findall(r'<Segment .*?</Segment>', rep, re.S) if re.search(r'<Download [^>]*complete="1" fileType="video"', g) and (m := re.search(r'endOffset="(\d+)"', g))]
            for p in near[-1:]:
                p.update(player='%s on %s' % (a('platform') or a('product'), a('device')), video='%s %s' % (a('videoProfile'), a('sourceVideoCodec')),
                         how={'copy': 'video sent as it is, repackaged', 'transcode': 'video converted to ' + a('videoCodec')}.get(a('videoDecision'), a('videoDecision')), received_s=max(got, default=0) // 1000)
    return plays


@tool()
def plex_playback(limit: int = 8) -> str:
    """Why did something not play, or stutter? Recent attempts to play in Plex, newest first, from Plex's own log: how far playback got, what the
    player reported, the player, and whether the video was sent as is or converted, with a verdict: file, network or player. Read only."""
    rows = []
    for p in playback(plex_logs())[::-1][:limit]:
        st = p['states']
        stuck, got = p['reached'] == 0 and 'buffering' in st, p.get('received_s')
        wait = len(p['stalls'])
        hung = st[-1] == 'buffering' and p['reached']
        v = 'stopped loading at %d:%02d and never went on in that player: connection lost, or the player was left open' % divmod(p['reached'], 60) if hung else 'opened and closed at once' if not stuck and not p['reached'] else 'played' if not stuck and wait < 3 else 'stalled %d times while playing: network or server speed' % wait if not stuck else \
            'never started, though the player had already received %d s of video: the player cannot decode this format, not the network' % got if got and got >= 15 else \
            'never started, and the player received almost no video: network or server' if got is not None else 'never started; Plex kept no report of what was sent'
        rows.append({**p, 'verdict': v})
    names = {m['ratingKey']: m for m in (plex('/library/metadata/' + ','.join(sorted({r['key'] for r in rows}))) or {}).get('Metadata', [])} if rows else {}
    title = lambda k: ' - '.join(x for x in (names.get(k, {}).get('grandparentTitle'), names.get(k, {}).get('title')) if x) or 'item ' + k
    return out([{'at': r['at'], 'title': title(r['key']), 'verdict': r['verdict'], 'reached_s': r['reached'], 'last_heard': r['last'], 'last_state': r['states'][-1],
                 **{k: r[k] for k in ('player', 'video', 'how', 'received_s') if k in r}} for r in rows] or 'no playback in the current log')


@tool()
def plex_mismatches(kind: str = 'all') -> str:
    """Compare Plex with the real files: movies and shows Plex matched to the wrong title, two shows merged into one, episodes Plex numbers differently from the
    file name, and files Plex does not have. Either side can be the wrong one: compare the file's
    minutes with each film. Two ids with the same name and year are usually harmless. kind: movies, shows or all. Fix a wrong match with plex_match. Read only."""
    if kind not in ('movies', 'shows', 'all'):
        return 'kind must be movies, shows or all'
    res: dict[str, Any] = {}
    if kind != 'shows':
        fs, wrong, gone = plex_files('radarr'), [], []
        for m in call('radarr', '/movie'):
            if not m['hasFile'] or not m.get('movieFile'):
                continue
            p = fs.get(in_plex('radarr', m['movieFile']['path']))
            if not p:
                ext = m['movieFile']['path'].rsplit('.', 1)[-1].lower()
                gone.append('%s (%s), radarr id %d, %.1f GB%s' % (m['title'], m['year'], m['id'], m['movieFile']['size'] / 1e9, ': a disc image (.%s), which Plex cannot play' % ext if ext in ('iso', 'img') else ''))
            elif guids(p).get('tmdb') != str(m['tmdbId']):
                wrong.append({'radarr_says': '%s (%s), %s min' % (m['title'], m['year'], m.get('runtime')), 'radarr_id': m['id'],
                              'file': m['movieFile']['path'].rsplit('/', 1)[-1], 'file_minutes': round((p.get('duration') or 0) / 60000), 'plex_says': '%s (%s)' % (p['title'], p.get('year')), 'plex_id': p['ratingKey'],
                              'tmdb': m['tmdbId'], 'plex_tmdb': guids(p).get('tmdb') or 'not matched'})
        res['movies'] = {'disagree': wrong, 'not_in_plex': gone}
    if kind != 'movies':
        fs = plex_files('sonarr')
        shows = {x['ratingKey']: x for x in plex('/library/sections/%s/all?type=2&includeGuids=1' % section('show')).get('Metadata', [])}
        folders: dict[str, dict[str, int]] = {}
        number: dict[str, list[str]] = {}
        for path, e in fs.items():
            top = path[len(PLEX_ROOTS['sonarr']):].split('/')[0]
            c = folders.setdefault(top, {})
            c[e['grandparentRatingKey']] = c.get(e['grandparentRatingKey'], 0) + 1
            ks = ep_keys(path.rsplit('/', 1)[-1])
            if ks and (e.get('parentIndex'), e.get('index')) not in ks:
                number.setdefault(top, []).append('%s is S%02dE%02d in Plex' % (path.rsplit('/', 1)[-1][:90], e.get('parentIndex') or 0, e.get('index') or 0))
        wrong, gone, holders = [], [], {}
        for s in call('sonarr', '/series'):
            if not (s.get('statistics') or {}).get('episodeFileCount'):
                continue
            top = in_plex('sonarr', s['path'])[len(PLEX_ROOTS['sonarr']):].split('/')[0]
            if top not in folders:
                gone.append('%s (%s), sonarr id %d: nothing in Plex' % (s['title'], s['year'], s['id']))
                continue
            have, plex_has = s['statistics']['episodeFileCount'], len({p for p in fs if p.startswith(PLEX_ROOTS['sonarr'] + top + '/')})
            if plex_has < have:  # Sonarr counts a double episode twice, so look at the files themselves
                lost = [f['path'].rsplit('/', 1)[-1] + (' (a sample clip)' if is_sample(f['path'], f['size']) else '') for f in call('sonarr', '/episodefile?seriesId=%d' % s['id']) if in_plex('sonarr', f['path']) not in fs]
                if lost:
                    gone.append({'show': '%s, sonarr id %d' % (s['title'], s['id']), 'files': len(lost), 'examples': lost[:5]})
            for k in folders[top]:
                holders.setdefault(k, []).append(s['title'])
                p = shows.get(k, {})
                if not same_show(s, p):
                    wrong.append({'sonarr_says': '%s (%s)' % (s['title'], s['year']), 'plex_says': '%s (%s)' % (p.get('title'), p.get('year')), 'plex_id': k,
                                  'tvdb': s.get('tvdbId'), 'plex_tvdb': guids(p).get('tvdb') or 'not matched', 'episodes': folders[top][k]})
        res['shows'] = {'disagree': wrong, 'merged_in_plex': [{'plex': shows.get(k, {}).get('title'), 'plex_id': k, 'shows': v} for k, v in holders.items() if len(v) > 1],
                        'numbered_differently': {k: {'count': len(v), 'examples': v[:4]} for k, v in number.items()}, 'not_in_plex': gone}
    return out(res)


def recent(app: str, item: int) -> list[str]:
    """The last few history lines for one title."""
    return ['%s %s: %s%s' % (h['date'][:16], h['event'], h['title'], ' (%s)' % h['message'] if h['message'] else '') for h in json.loads(history(app, 6, '', item))]


@tool()
def why_not_in_plex(title: str, season: int = 0) -> str:
    """Why can't I see this in Plex? Follows a movie, show (season: just that one), artist or album through every step: known, monitored, released,
    downloading, blocked, file on disk, seen by Plex, matched to the right title. Names the first step that fails and the next thing to do. Read only."""
    if not title.strip():
        return 'which title?'
    res: list[dict] = []
    waiting = {a: queue_of(a) for a in APPS}

    def downloads(app: str, ref: str, ids: set) -> list[str]:
        return sorted({'%s: %d%%, %s%s' % (q['title'], pct(q), q.get('trackedDownloadState'), ' (%s)' % qmsgs(q)[:200] if qmsgs(q) else '') for q in waiting[app] if q.get(ref) in ids})

    def best(rows: list[dict], *names: str) -> list[dict]:
        exact = [x for x in rows if any(norm(x.get(n) or '') == norm(title) != '' for n in names)]
        word = lambda n: ' ' + norm(title) in ' ' + norm(n) if norm(title) and re.match(r'[ -~]+$', title) else named(title, n)  # 'Ado' is not in 'Soldado'
        return (exact or [x for x in rows if not only_exact and any(word(x.get(n) or '') for n in names)])[:4]
    lib = {'m': call('radarr', '/movie') if not season else [], 's': call('sonarr', '/series'), 'a': call('lidarr', '/artist') if not season and 'lidarr' in APPS else []}
    only_exact = any(norm(x.get(n) or '') == norm(title) != '' for rows, n in ((lib['m'], 'title'), (lib['s'], 'title'), (lib['a'], 'artistName')) for x in rows)
    movies = best(lib['m'], 'title', 'originalTitle')
    fs = plex_files('radarr') if movies else {}
    for m in movies:
        busy = downloads('radarr', 'movieId', {m['id']})
        p = fs.get(in_plex('radarr', m['movieFile']['path'])) if m.get('movieFile') else None
        if p and guids(p).get('tmdb') == str(m['tmdbId']):
            v = 'it is in Plex, as %s (%s)' % (p['title'], p.get('year'))
        elif p:
            v = 'it is in Plex under the wrong title, %s (%s): plex_match(%s, tmdb=%d)' % (p['title'], p.get('year'), p['ratingKey'], m['tmdbId'])
        elif m['hasFile'] and m['movieFile']['path'].lower().endswith(('.iso', '.img')):
            v = 'the file is a disc image, which Plex cannot play; it needs a normal release instead'
        elif m['hasFile']:
            v = "Radarr has the file but Plex does not: plex_rescan('radarr', %r)" % m['path']
        elif busy:
            v = 'it is in the download queue'
        elif not m['monitored']:
            v = 'Radarr has it unmonitored, so it is not being looked for'
        elif not m.get('isAvailable'):
            v = 'it is not released yet, by Radarr\'s dates'
        else:
            v = "monitored and released, but nothing is downloading: look at releases('radarr', %d)" % m['id']
        res.append({'movie': '%s (%s), radarr id %d' % (m['title'], m['year'], m['id']), 'verdict': v, 'downloads': busy, 'history': [] if p else recent('radarr', m['id'])})
    shows = best(lib['s'], 'title')
    fs = plex_files('sonarr') if shows else {}
    px = {x['ratingKey']: x for x in plex('/library/sections/%s/all?type=2&includeGuids=1' % section('show')).get('Metadata', [])} if shows else {}
    for s in shows:
        eps = [e for e in call('sonarr', '/episode?seriesId=%d' % s['id']) if (e['seasonNumber'] == season if season else e['seasonNumber'])]
        now = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
        lab = lambda es: ', '.join('S%02dE%02d' % (e['seasonNumber'], e['episodeNumber']) for e in es[:15]) + (' and %d more' % (len(es) - 15) if len(es) > 15 else '')
        held = call('sonarr', '/episodefile?seriesId=%d' % s['id'])
        paths = {f['id']: in_plex('sonarr', f['path']) for f in held}
        clips = {f['id'] for f in held if is_sample(f['path'], f['size'])}
        unseen = [e for e in eps if e['hasFile'] and paths.get(e['episodeFileId']) not in fs]
        wrong = {fs[paths[e['episodeFileId']]]['grandparentRatingKey'] for e in eps if e['hasFile'] and paths.get(e['episodeFileId']) in fs}
        wrong = {k for k in wrong if not same_show(s, px.get(k, {}))}
        lack = [e for e in eps if not e['hasFile'] and (e.get('airDateUtc') or '9') <= now]
        queued = {q.get('episodeId') for q in waiting['sonarr']}
        steps = []
        for k in sorted(wrong):
            steps.append('Plex has it under the wrong title, %s: plex_match(%s, tvdb=%d)' % (px.get(k, {}).get('title'), k, s['tvdbId']))
        clip = [e for e in unseen if e['episodeFileId'] in clips]
        unseen = [e for e in unseen if e['episodeFileId'] not in clips]
        if clip:
            steps.append("Sonarr has only a sample clip, not the episode: %s; look in the `folder` for the real file, or at releases('sonarr', %d, season=N)" % (lab(clip), s['id']))
        if unseen:
            steps.append("on disk but not in Plex: %s: plex_rescan('sonarr', %r)" % (lab(unseen), s['path']))
        for es, why in (([e for e in lack if e['id'] in queued], 'in the download queue'),
                        ([e for e in lack if e['id'] not in queued and not (e['monitored'] and s['monitored'])], 'unmonitored, so not looked for'),
                        ([e for e in lack if e['id'] not in queued and e['monitored'] and s['monitored']], "monitored and aired but nothing downloading; look at releases('sonarr', %d, season=N)" % s['id'])):
            if es:
                steps.append('%s: %s' % (why, lab(es)))
        coming = sum(1 for e in eps if not e['hasFile'] and (e.get('airDateUtc') or '9') > now)
        res.append({'show': '%s (%s), sonarr id %d%s' % (s['title'], s['year'], s['id'], ', season %d' % season if season else ''),
                    'verdict': steps or ('no such season' if not eps else 'every aired episode is in Plex'), 'have': '%d of %d' % (sum(e['hasFile'] for e in eps), len(eps)), **({'not_aired_yet': coming} if coming else {}),
                    'downloads': downloads('sonarr', 'seriesId', {s['id']}), 'history': recent('sonarr', s['id']) if steps else []})
    artists = best(lib['a'], 'artistName')
    albums = best(call('lidarr', '/album'), 'title') if not season and not only_exact and not artists and 'lidarr' in APPS else []
    if artists:
        ids = {a['id'] for a in artists[:2]}
        albums = [b for b in call('lidarr', '/album') if b['artistId'] in ids and (b['monitored'] or (b.get('statistics') or {}).get('trackFileCount'))]
    fs = plex_files('lidarr') if albums else {}
    fine = 0
    idle: list[str] = []
    for b in albums[:80]:
        st = b.get('statistics') or {}
        files = call('lidarr', '/trackfile?albumId=%d' % b['id']) if st.get('trackFileCount') else []
        unseen = [f for f in files if in_plex('lidarr', f['path']) not in fs]
        busy = downloads('lidarr', 'albumId', {b['id']})
        if files and not unseen and len(files) >= st.get('totalTrackCount', 0):
            fine += 1
            if artists:
                continue
            v = 'it is in Plex'
        elif unseen:
            v = "%d of %d files on disk are not in Plex: plex_rescan('lidarr', %r)" % (len(unseen), len(files), unseen[0]['path'].rsplit('/', 1)[0])
        elif busy:
            v = 'in the download queue; if it is stuck on its name, lidarr_autoimport'
        elif files:
            v = 'in Plex with %d of %d tracks' % (len(files), st.get('totalTrackCount', 0))
        elif not b['monitored'] or not b['artist']['monitored']:
            v = 'unmonitored, so not looked for'
        elif (b.get('releaseDate') or '9') > time.strftime('%Y-%m-%d'):
            v = 'not released yet'
        else:
            v = "monitored but nothing downloading: look at releases('lidarr', %d)" % b['id']
            if artists:
                idle.append('%s [%s] id %d' % (b['title'], b.get('albumType'), b['id']))
                continue
        res.append({'album': '%s - %s [%s], album id %d' % (b['artist']['artistName'], b['title'], b.get('albumType'), b['id']), 'verdict': v, 'downloads': busy})
    if artists:
        res.append({'artist': ', '.join(a['artistName'] for a in artists[:2]), 'albums_fully_in_plex': fine, 'monitored_but_nothing_downloading': idle,
                    **({'not_looked_at': len(albums) - 80} if len(albums) > 80 else {})})
    loose = sorted({'%s: %s, %s' % (a, q['title'], qmsgs(q)[:150] or q.get('trackedDownloadState')) for a in APPS for q in waiting[a]
                    if not (q.get('movieId') or q.get('seriesId') or q.get('artistId')) and named(title, q['title'].replace('.', ' '))})
    if loose:
        res.append({'finished_or_downloading_but_matched_to_nothing': loose, 'next': 'import_movie or import_pack'})
    if not res:
        other = json.loads(library_check([title]))[title]
        return out({'verdict': 'not in Radarr, Sonarr or Lidarr, so nothing is looking for it', 'elsewhere': other, 'next': 'ask the user whether to add it'})
    return out(res)


DISC = ('BR-DISK', 'Raw-HD', 'DVD-R')  # qualities that are whole discs


@tool()
def profiles(app: str = 'all') -> str:
    """Quality profiles of radarr and sonarr: what each one allows, whether it lets disc images (ISO, BR-DISK, DVD-R) or unreadable names through,
    whether it upgrades, and how many titles use it. Also lists the disc images already in the library with the date they were added and
    how they came in. Read only."""
    res: dict[str, Any] = {}
    for a in ('radarr', 'sonarr') if app == 'all' else (app,):
        if a not in ('radarr', 'sonarr'):
            return 'app must be radarr, sonarr or all'
        items = call(a, '/movie' if a == 'radarr' else '/series')
        rows = []
        for p in call(a, '/qualityprofile'):
            on = [q['quality']['name'] for i in p['items'] if i['allowed'] for q in (i.get('items') or [i])]
            rows.append({'profile': p['name'], 'titles': sum(x['qualityProfileId'] == p['id'] for x in items), 'upgrades': p['upgradeAllowed'],
                         'lets_disc_images_in': [q for q in on if q in DISC], 'lets_unreadable_names_in': 'Unknown' in on, 'allows': on})
        res[a] = {'profiles': rows}
        if a == 'radarr':
            found = []
            for m in items:
                f = m.get('movieFile') or {}
                if f and (re.search(r'(?i)\.(iso|img)$', f['path']) or f['quality']['quality']['name'] in DISC):
                    ev = {h['eventType'] for h in call('radarr', '/history/movie?movieId=%d' % m['id']) if h['date'][:19] <= f['dateAdded'][:19]}  # a later grab did not bring this file
                    found.append({'title': '%s (%s), id %d' % (m['title'], m['year'], m['id']), 'file': f['path'].rsplit('/', 1)[-1], 'gb': round(f['size'] / 1e9, 1), 'added': f['dateAdded'][:10],
                                  'quality': f['quality']['quality']['name'], 'came_in': 'downloaded by Radarr' if 'grabbed' in ev else 'no download recorded: probably already in the folder, or put there by hand'})
            res[a]['disc_images_in_library'] = found
    return out(res)


@tool()
def folder(app: str, path: str) -> str:
    """What is really in a folder as the app sees it (in its library or the finished downloads): subfolders, videos, and other files counted by type
    (so archives such as .rar parts show up). Read only."""
    if app not in APPS:
        return 'app must be radarr, sonarr or lidarr'
    d = call(app, '/filesystem?includeFiles=true&path=' + urllib.parse.quote(path.rstrip('/') + '/'))
    kinds: dict[str, dict] = {}
    for f in d.get('files') or []:
        ext = (f.get('extension') or '').lower()
        ext = '.rar parts' if re.fullmatch(r'\.(rar|r\d\d)', ext) else ext or 'no extension'
        k = kinds.setdefault(ext, {'files': 0, 'gb': 0.0, 'names': []})
        k['files'] += 1
        k['gb'] += f['size'] / 1e9
        k['names'].append(f['name'])
    for ext, k in kinds.items():
        k['gb'] = round(k['gb'], 2)
        if ext == '.rar parts':
            k['names'] = k['names'][:1]
        elif len(k['names']) > 40:
            k['names'] = k['names'][:40] + ['and %d more' % (len(k['names']) - 40)]
    return out({'folder': path, 'folders': [x['name'] for x in d.get('directories') or []], 'files': kinds or 'none (or no such folder)'})


def finished(app: str, command: int, seconds: int = 120) -> str:
    """Wait for a command and say how it ended."""
    state = 'queued'
    for _ in range(max(1, seconds // 2)):
        state = call(app, '/command/%d' % command)['status']
        if state not in ('queued', 'started'):
            break
        time.sleep(2)
    return state


@tool()
def rename_files(app: str, item_id: int, season: int = -1, file_ids: list[int] | None = None, confirm: bool = False) -> str:
    """Give files the app's own standard names (sonarr: series id, optionally one season; radarr: movie id). Without confirm: the list of old and
    new names with file ids. file_ids: only these. Refuses a name another file already has. Torrents are not touched."""
    if app not in ('radarr', 'sonarr'):
        return 'app must be radarr or sonarr'
    ref, fid = ('movieId', 'movieFileId') if app == 'radarr' else ('seriesId', 'episodeFileId')
    look = '/rename?%s=%d' % (ref, item_id) + ('&seasonNumber=%d' % season if app == 'sonarr' and season >= 0 else '')
    every = call(app, look)
    todo = [r for r in every if file_ids is None or r[fid] in file_ids]
    unknown = sorted(set(file_ids or []) - {r[fid] for r in every})
    if unknown:
        return 'nothing renamed: no rename is due for file ids %s' % unknown
    if not todo:
        return 'nothing to rename'
    item = call(app, '/%s/%d' % ('movie' if app == 'radarr' else 'series', item_id))
    base = item['path'].rstrip('/') + '/'
    files = [item['movieFile']] if app == 'radarr' else call('sonarr', '/episodefile?seriesId=%d' % item_id)
    owner = {f['path'].lower(): f['id'] for f in files}
    new = [(base + r['newPath']).lower() for r in todo]
    clash = [r['newPath'] for r, n in zip(todo, new) if owner.get(n, r[fid]) != r[fid] or new.count(n) > 1]
    if clash:
        return out({'refused': 'another file already has, or would get, the same name', 'names': clash})
    plan = [{'file_id': r[fid], 'from': r['existingPath'], 'to': r['newPath']} for r in todo]
    if not confirm:
        return out({'title': item['title'], 'would_rename': plan, 'note': 'nothing done; call again with confirm=True'})
    c = call(app, '/command', {'name': 'RenameFiles', ref: item_id, 'files': [r[fid] for r in todo]})
    state = finished(app, c['id'])
    left = {r[fid] for r in call(app, look)}
    plex_rescan(app, item['path'])
    if state in ('queued', 'started'):
        return out({'still_running': c['id'], 'done_so_far': len(plan) - len(left & {p['file_id'] for p in plan}), 'of': len(plan), 'next': 'import_status with that command_id, then plex_rescan'})
    return out({'renamed': [p for p in plan if p['file_id'] not in left], 'NOT_renamed': [p for p in plan if p['file_id'] in left], 'command': state, 'plex': 'rescan started'})


@tool()
def change_movie(movie_id: int, tmdb: int, confirm: bool = False) -> str:
    """Radarr lists a file as the wrong film: make the entry the right one (by tmdb id) and keep the file, folder, profile and monitoring.
    Radarr cannot change an entry, so it is taken out without its files and added again at the same folder; its history is lost. Without
    confirm: the plan, with the file's length against both films. The new entry is never searched for."""
    old = call('radarr', '/movie/%d' % movie_id)
    if not old['hasFile']:
        return 'refused: this entry has no file; use remove_title and add'
    if any(q.get('movieId') == movie_id for q in queue_of('radarr')):
        return 'refused: it has a download in the queue'
    new = call('radarr', '/movie/lookup/tmdb?tmdbId=%d' % tmdb)
    if not new or new.get('tmdbId') != tmdb:
        return 'no film with that tmdb id'
    if new.get('id') or any(m['tmdbId'] == tmdb for m in call('radarr', '/movie')):
        return 'refused: %s (%s) is already in Radarr' % (new['title'], new['year'])
    f = old['movieFile']
    plan = {'from': '%s (%s), %s min' % (old['title'], old['year'], old.get('runtime')), 'to': '%s (%s), %s min' % (new['title'], new['year'], new.get('runtime')),
            'file': f['path'], 'file_length': (f.get('mediaInfo') or {}).get('runTime'), 'gb': round(f['size'] / 1e9, 2)}
    if not confirm:
        return out({'plan': plan, 'note': 'nothing done; call again with confirm=True'})

    def entry(m: dict) -> dict:
        m = {k: v for k, v in m.items() if k not in ('id', 'movieFile', 'movieFileId', 'statistics', 'rootFolderPath', 'folderName')}
        return {**m, **{k: old[k] for k in ('path', 'qualityProfileId', 'monitored', 'minimumAvailability', 'tags')}, 'addOptions': {'searchForMovie': False}}

    call('radarr', '/movie/%d?deleteFiles=false&addImportExclusion=false' % movie_id, method='DELETE')
    try:
        r = call('radarr', '/movie', entry(new))
    except Exception as e:  # a slow answer is not a no: look before putting the old one back
        lost = 'Radarr now has no entry for %s; add tmdb %d again by hand (the file is untouched)' % (old['path'], old['tmdbId'])
        try:
            r = next((m for m in call('radarr', '/movie') if m['tmdbId'] == tmdb), None)
            back = None if r else call('radarr', '/movie', entry(old))
        except Exception as e2:
            raise RuntimeError('the new film could not be added (%s), nor the old entry put back (%s). %s' % (e, e2, lost)) from e
        if back:
            raise RuntimeError('the new film could not be added, so the old entry was put back as id %d: %s' % (back['id'], e)) from e
    for _ in range(30):  # it scans the folder by itself after adding
        m = call('radarr', '/movie/%d' % r['id'])
        if m['hasFile']:
            break
        time.sleep(2)
    how = 'found by itself'
    if not m['hasFile']:
        how = 'changed to id %d, but the file is not linked; rescan it in Radarr' % r['id']
        c = [x for x in call('radarr', '/manualimport?filterExistingFiles=false&folder=' + urllib.parse.quote(old['path'])) if x['path'] == f['path']]
        if c:
            cmd = call('radarr', '/command', {'name': 'ManualImport', 'importMode': 'auto', 'files': [
                {'path': f['path'], 'movieId': r['id'], 'quality': f['quality'], 'languages': f['languages'], 'releaseGroup': f.get('releaseGroup') or '', 'indexerFlags': f.get('indexerFlags', 0)}]})
            how = 'linked by hand: ' + finished('radarr', cmd['id'])
        m = call('radarr', '/movie/%d' % r['id'])
    linked = (m.get('movieFile') or {}).get('path')
    return out({'changed' if linked == f['path'] else 'CHANGED, BUT THAT FILE IS NOT LINKED': plan, 'new_id': r['id'], 'file': how, **({'linked_instead': linked} if linked and linked != f['path'] else {}),
                'next': 'rename_files for the file name, then plex_item'})


def field(obj: Any, keys: list[str]) -> Any:
    """The value at a dotted path, through lists; None if it is not there."""
    if isinstance(obj, list):
        got = [v for v in (field(x, keys) for x in obj) if v is not None]
        return got or None
    if not keys:
        return obj
    return field(obj[keys[0]], keys[1:]) if isinstance(obj, dict) and keys[0] in obj else None


def only(obj: Any, fields: str) -> Any:
    """Just these comma-separated dotted fields of a record, a list of records or a page of them."""
    want = [f.strip() for f in fields.split(',') if f.strip()]
    page = isinstance(obj, dict) and isinstance(obj.get('records'), list)
    rows = obj['records'] if page else obj if isinstance(obj, list) else [obj]
    small = [{f: v for f in want if (v := field(r, f.split('.'))) is not None} for r in rows]
    absent = [f for f in want if rows and not any(f in r for r in small)]
    res: Any = small if page or isinstance(obj, list) else small[0]
    if page:
        res = {'totalRecords': obj.get('totalRecords'), 'records': small}
    if absent:
        res = {'result': res, 'no_such_field_or_empty': absent, 'it_has': sorted({k for r in rows[:20] if isinstance(r, dict) for k in r})}
    return res


@tool()
def api(app: str, method: str, path: str, body: str = '', confirm: bool = False, fields: str = '') -> str:
    """Raw API call for anything the other tools do not cover. app: sonarr, radarr (v3) or lidarr (v1);
    path after the version, e.g. '/qualityprofile' or '/command'. body: JSON text. fields: return only these,
    comma separated, dots for nested ones, e.g. 'id,title,movieFile.quality.quality.name'; always give it for movies, shows, history and
    other large records. GET is free; any other
    method needs confirm=True, and needs the user's approval when it deletes or changes settings."""
    method = method.upper()
    if method != 'GET' and not confirm:
        return 'not sent: %s %s changes state; call again with confirm=True' % (method, path)
    res = call(app, path, json.loads(body) if body else None, method=method)
    if method != 'GET' and not fields and isinstance(res, (list, dict)):   # a write echoes whole records: say what changed instead
        recs = res if isinstance(res, list) else [res]
        names = [str(r.get('title') or r.get('name') or r.get('id')) for r in recs if isinstance(r, dict)]
        return '%s %s: done, %d record(s): %s' % (method, path, len(recs), ', '.join(names[:20]) + (' and more' if len(names) > 20 else ''))
    return out(only(res, fields) if fields and res is not None else res)


if __name__ == '__main__':
    if os.path.exists(EXTRAS):  # restarted during a subtitle import
        try: _cmd = json.load(open(EXTRAS)).get('command', 0)
        except ValueError: _cmd = None; print('extras-setting.json is unreadable: check Sonarr\'s Import Extra Files setting, then delete it', file=sys.stderr)
        if _cmd is not None: threading.Thread(target=extras_back, args=(_cmd,), daemon=True).start()
    mcp.run('stdio')
