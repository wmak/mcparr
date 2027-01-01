"""Safety checks with fakes; nothing real is touched, and no settings file is needed. Run: python test_server.py"""
import json, os, sys, tempfile
with tempfile.NamedTemporaryFile('w', suffix='.env', delete=False) as f:
    f.write(''.join('%s_URL=http://%s.example\n%s_API_KEY=not-a-real-key\n' % (x, x.lower(), x) for x in ('SONARR', 'RADARR', 'LIDARR', 'JACKETT', 'PLEX', 'DELUGE')))
    f.write('SEED_TRACKERS=strict-tracker\nSEED_MIN_DAYS=10\nSEED_IDLE_DAYS=10\nPOSTERS_DIR=/nowhere\n')
os.environ['ARR_ENV'] = f.name
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import server as s
os.remove(f.name)
s.SECTIONS.update(movie='1', show='2', artist='3')
REAL_CALL = s.call
s.CHANGES = tempfile.mktemp()

sent = []
T = {'name': 'Show.S01', 'progress': 100, 'save_path': '/finished', 'total_size': 1e9, 'trackers': [{'url': 'http://public.example/announce'}],
     'private': False, 'total_uploaded': 0, 'seeding_time': 5}
box = {'t': dict(T), 'hist': [], 'found': [], 'eps': [], 'free': 900e9, 'extras': False}


def rpc(*calls):
    r = []
    for c in calls:
        if c[0] == 'core.remove_torrent':
            sent.append(c); box['t'] = None
        r.append({'ab': box['t']} if box['t'] else {})
    return r


def call(app, path, data=None, method=None, timeout=0):
    if data is not None or method not in (None, 'GET'):
        sent.append((path, data)); return {'id': 1}
    if path.startswith('/history'): return {'records': box['hist'] if app == 'sonarr' else []}
    if path.startswith('/series/'): return {'id': 1, 'title': 'Show', 'path': '/data/Show', 'tvdbId': 1}
    if path.startswith('/manualimport'): return box['found']
    if path.startswith('/episode'): return box['eps']
    if path.startswith('/queue'): return {'records': []}
    if path.startswith('/rootfolder'): return [{'path': '/data/', 'freeSpace': box['free']}]
    if path.startswith('/config'): return {'importExtraFiles': box['extras'], 'extraFileExtensions': 'srt'}
    raise AssertionError(path)


s.deluge_rpc, s.call, s.time.sleep = rpc, call, lambda n: None
tl = [{'url': 'https://strict-tracker.example/a/announce'}]
F = lambda n: {'path': '/finished/Show.S01/' + n, 'size': 1e9, 'quality': {'quality': {'name': 'HDTV-1080p'}}, 'languages': []}
E = lambda n, has: {'id': n, 'seasonNumber': 1, 'episodeNumber': n, 'hasFile': has}

# deluge_remove: the 10-day rule, uploads, unimported, unconfirmed
ok = [{'downloadId': 'AB', 'eventType': 'downloadFolderImported'}]
for change, hist in (({'trackers': tl}, ok), ({'trackers': tl, 'seeding_time': 11 * 86400, 'total_uploaded': 1e9}, ok), ({'trackers': []}, ok), ({}, [])):
    box.update(t={**T, **change}, hist=hist)
    assert 'refused' in json.loads(s.deluge_remove('ab', True)) and not sent, change
box.update(t=dict(T), hist=ok)
assert 'would_remove' in s.deluge_remove('ab') and not sent
assert s.deluge_remove('ab', True).startswith('removed') and len(sent) == 1
box['t'] = {**T, 'trackers': tl, 'seeding_time': 11 * 86400}
assert 'would_remove' in s.deluge_remove('ab')

# deluge_remove: never started, so no copy to lose; any data, an unknown figure or the seeding rule still stops it
none = {'total_done': 0, 'all_time_download': 0, 'progress': 0.0, 'state': 'Downloading'}
for live, change, goes in ((none, {}, True), ({**none, 'total_done': 9}, {}, False), ({**none, 'all_time_download': None}, {}, False), (none, {'trackers': tl}, False)):
    sent.clear(); box.update(t={**T, **change}, hist=[])
    s.deluge_rpc = lambda *c: [live] if c[0][0] == 'core.get_torrent_status' else rpc(*c)
    assert 'would_remove' in s.deluge_remove('ab') if goes else 'refused' in s.deluge_remove('ab')
    assert not sent and s.deluge_remove('ab', True).startswith('removed') == goes and len(sent) == goes
s.deluge_rpc = rpc

# import_pack
sent.clear(); box['t'] = dict(T)
box.update(found=[F('Show.S01E01.mkv'), F('Show.S01E02E03.mkv'), F('Show.S01E02.PROPER.mkv'), F('Show.S01E09.mkv'), F('extras.mkv'), F('Show.S01E04.sample.mkv')],
           eps=[E(1, True), E(2, False), E(3, False), E(4, False)])
p = json.loads(s.import_pack('ab', '1'))['plan']
assert p['files'] == 1 and p['skipped_already_have'] == 1 and len(p['problems']) == 3 and p['still_missing_after'] == ['S01E04'] and len(p['doubles']) == 1, p
assert not sent
assert json.loads(s.import_pack('ab', '1', replace=True))['plan']['replaces_existing'] == 1
s.import_pack('ab', '1', confirm=True)
assert sent[0][1]['importMode'] == 'copy' and [f['episodeIds'] for f in sent[0][1]['files']] == [[2, 3]]
sent.clear()
box.update(found=[F('Show.S05E01.Finale.mkv')], eps=[E(1, True), {'id': 77, 'seasonNumber': 0, 'episodeNumber': 4, 'hasFile': False}])
assert 'no such episode' in json.loads(s.import_pack('ab', '1'))['nothing_to_import']['problems'][0]
p = json.loads(s.import_pack('ab', '1', seasons=[0], remap={'S05E01': 's00e04'}))['plan']
assert p['files'] == 1 and p['episodes_by_season'] == {'0': 1} or p['episodes_by_season'] == {0: 1}, p
assert 'remap is like' in s.import_pack('ab', '1', remap={'finale': 'S00E04'}) and not sent
box.update(found=[F('Show.S01E01.mkv'), F('Show.S01E02E03.mkv'), F('Show.S01E02.PROPER.mkv'), F('Show.S01E09.mkv'), F('extras.mkv'), F('Show.S01E04.sample.mkv')],
           eps=[E(1, True), E(2, False), E(3, False), E(4, False)])
sent.clear()
box['free'] = 200e9
assert 'refused' in s.import_pack('ab', '1', confirm=True) and not sent
box['free'] = 900e9; box['t'] = {**T, 'progress': 80}
assert 'not ready' in s.import_pack('ab', '1', confirm=True) and not sent

# languages
P = s.language_problem
assert P('Japanese', {'audioLanguages': 'eng'}) and P('Japanese', {'audioLanguages': 'jpn'}) and P('English', {'audioLanguages': 'eng'}) == ''
assert P('Japanese', {'audioLanguages': 'jap/eng'}, ['eng (separate)']) == '' and P('Japanese', {'audioLanguages': 'und'}) == ''
assert s.ep_keys('A.S01E01E02.mkv') == [(1, 1), (1, 2)] and s.ep_keys('movie.1080p.mkv') == []
assert s.ep_keys('[g].Show.Season.2.Episode.01.A.Title.1080p.mkv') == [(2, 1)] and s.ep_keys('Show Season 2 1080p.mkv') == []

# names
assert s.norm('Léon & Shōgun') == 'leon and shogun' and s.norm('君の名は。') == '君の名は' and s.norm("Howl's") == 'howls'
assert not s.named('君の名は', 'Heat') and not s.named('!!', 'Heat') and s.named('', 'Heat') and s.named('パプリカ', '映画 パプリカ')

# grab: a season Sonarr could not parse; add: exact names only, chosen seasons only
box['season'] = [{'guid': 'g', 'quality': {'q': 1}, 'languages': [{'name': 'Unknown'}]}]
shows = [{'title': 'Show', 'year': 2000, 'seasons': [{'seasonNumber': n} for n in (0, 1, 2)]}, {'title': 'Show Two', 'year': 2001}]
state = {'eps': []}
plain = s.call


def call2(app, path, data=None, method=None, timeout=0):
    if path.startswith('/release?'): return box['season']
    if path.startswith('/series/lookup'): return box['look']
    if path.startswith('/qualityprofile'): return [{'id': 4, 'name': 'HD-1080p'}]
    if method == 'DELETE': sent.append((path, data)); return None
    if path.startswith('/queue'): return {'records': [{'id': 7, 'title': 'T', 'downloadId': 'AB', 'indexer': box.get('idx', 'Public')}]}
    if path == '/series' and data:
        sent.append((path, data)); state['eps'] = [{'id': n, 'seasonNumber': n, 'monitored': False, 'hasFile': False} for n in (0, 1, 2)]
        return {'id': 1, 'title': 'Show', 'year': 2000}
    if path.startswith('/series/') and data is None: return {'id': 1, 'originalLanguage': {'name': 'Japanese'}, 'seasons': [{'seasonNumber': n} for n in (0, 1, 2)]}
    if path.startswith('/episode?') : return state['eps'] or box['eps']
    if path == '/episode/monitor':
        for e in state['eps']:
            if e['id'] in data['episodeIds']: e['monitored'] = data['monitored']
        return None
    return plain(app, path, data, method)


s.call = call2
sent.clear()
assert 'grabbed for all 4' in s.grab('sonarr', 'g', 1, override_parent_id=1, override_season=1)
assert sent[0][1]['shouldOverride'] and sent[0][1]['episodeIds'] == [1, 2, 3, 4] and sent[0][1]['languages'] == [{'name': 'Japanese'}]
sent.clear()
assert 'no longer' in s.grab('sonarr', 'other', 1, override_parent_id=1, override_season=1) and not sent
box['look'] = shows[1:]
assert 'nothing_added' in s.add('sonarr', 'Show') and not sent
box['look'] = shows + [{'title': 'Show', 'year': 1980}]
assert 'more than one' in s.add('sonarr', 'Show') and not sent
assert 'has seasons' in s.add('sonarr', 'Show', year=2000, seasons=[9]) and not sent
try: s.add('sonarr', 'Show', year=2000, profile='Nope'); raise SystemExit('accepted a bad profile')
except ValueError as e: assert 'HD-1080p' in str(e) and not sent
assert 'season 2 (1 episodes), searching' in s.add('sonarr', 'Show', year=2000, seasons=[2], search_now=True)
assert sent[0][1]['addOptions'] == {'searchForMissingEpisodes': False, 'monitor': 'none'}
assert [e['monitored'] for e in state['eps']] == [False, False, True] and [d['seasonNumber'] for _, d in sent if d.get('name') == 'SeasonSearch'] == [2]

# removals: the preview says when the seeding rule forbids it; a hand import never moves files
sent.clear(); box['t'] = {**T, 'trackers': tl}
assert 'REFUSED' in s.queue_remove('sonarr', 7, True) and not sent
box['t'] = dict(T)
assert 'would_remove' in s.queue_remove('sonarr', 7, True) and not sent
try: s.guard_removal('sonarr', 'POST', '/command', {'name': 'ManualImport', 'importMode': 'Move'}); raise SystemExit('allowed a move')
except RuntimeError: pass

# clearing a leftover never touches Deluge; every other form of removal is still checked
L = s.leaves_torrent
assert L('/queue/7?removeFromClient=false&blocklist=false')
for bad in ('/queue/7', '/queue/7?removeFromClient=false', '/queue/7?removeFromClient=true&blocklist=false', '/queue/7?removeFromClient=false&blocklist=true',
            '/queue/7?removeFromClient=false&blocklist=false&removeFromClient=true', '/queue/bulk?removeFromClient=false&blocklist=false',
            '/queue/7?removeFromClient=false&blocklist=false&changeCategory=true', '/series/7?removeFromClient=false&blocklist=false'):
    assert not L(bad), bad
sent.clear(); box['t'] = {**T, 'trackers': tl}
assert 'cannot go with' in s.queue_remove('sonarr', 7, True, True, keep_torrent=True) and not sent
assert 'stays' in s.queue_remove('sonarr', 7, keep_torrent=True) and not sent
assert 'stays' in s.queue_remove('sonarr', 7, confirm=True, keep_torrent=True) and sent == [('/queue/7?removeFromClient=false&blocklist=false', None)]

# an app that crashes on an unmatched download: its label comes off, unless that could affect seeding
def crash(app, path, data=None, method=None, timeout=0):
    if method == 'DELETE': raise RuntimeError('HTTP 500 System.NullReferenceException')
    return {'records': [] if labels['now'] == '' else [{'id': 7, 'title': 'T', 'downloadId': 'AB', 'indexer': 'Nyaasi'}]}
def lrpc(*c):
    if c[0][0] == 'label.set_torrent': labels['now'] = c[0][2]
    return [{'ab': box['t']} if x[0] == 'core.get_torrents_status' else {'label': 'tv'} if x[0] == 'core.get_torrent_status' else {'apply_queue': labels['apply']} for x in c]
s.call, s.deluge_rpc = crash, lrpc
for tr, app_, gone in ((tl, False, False), ([{'url': 'http://public.example'}], True, False), ([{'url': 'http://public.example'}], False, True)):
    labels = {'now': 'tv', 'apply': app_}; box['t'] = {**T, 'trackers': tr}
    assert s.queue_remove('sonarr', 7, confirm=True, keep_torrent=True).startswith('cleared') == gone and (labels['now'] == '') == gone
s.deluge_rpc = rpc

# a failing tool says why, without keys
import asyncio
try: asyncio.run(s.mcp.call_tool('find', {'app': 'nope', 'term': 'x'})); raise SystemExit('no error')
except s.ToolError as e: assert 'app must be' in str(e), e

# the rest, against one more fake
import tempfile
s.EXTRAS = tempfile.mktemp()
W = {'mm': {'id': 1, 'importExtraFiles': False, 'extraFileExtensions': 'nfo'}, 'albums': [{'id': n, 'title': x} for n, x in enumerate(('Alive', 'Alive 2', 'Dawn'), 1)],
     'artist': {'id': 5, 'monitored': False}, 'movie': {'id': 3, 'title': 'Heat', 'year': 1995, 'hasFile': False, 'path': '/data/Heat'}, 'cmd': ['started', 'completed'],
     'series': {'id': 1, 'title': 'Show', 'path': '/data/Show', 'monitored': False, 'seasons': [{'seasonNumber': 1, 'monitored': False}, {'seasonNumber': 2, 'monitored': False}]}, 'q': [], 'ratio': 10000}


def call3(app, path, data=None, method=None, timeout=0):
    if data is not None:
        sent.append((path, data))
        if path.startswith('/config/'): W['mm'] = dict(data)
        return {'id': 9}
    if path.startswith('/command/'): return {'status': W['cmd'].pop(0)}
    if path.startswith('/config/'): return dict(W['mm'])
    if path.startswith('/album?'): return W['albums']
    if path.startswith('/artist/'): return dict(W['artist'])
    if path.startswith('/movie/'): return W['movie']
    if path.startswith('/series/'): return json.loads(json.dumps(W['series']))
    if path.startswith('/queue'): return {'records': W['q']}
    if path.startswith('/indexer'): return [{'name': 'Strict Tracker', 'fields': [{'name': 'seedCriteria.seedRatio', 'value': W['ratio']}]}]
    return plain(app, path, data, method)


s.call = call3
sent.clear()
assert 'unclear' in s.pick_albums(5, ['Alive', 'Nope'], True) and not sent
assert 'Alive (album id 1), searching' in s.pick_albums(5, ['alive'], True)
assert [x[0] for x in sent] == ['/artist/5', '/album/monitor', '/command'] and sent[1][1]['albumIds'] == [1]
sent.clear()
assert 'nothing changed' in s.set_series_type([1], 'cartoon') and not sent
s.call = lambda app, path, data=None, method='GET': sent.append((path, data)) or [{'title': 'Ajin', 'seriesType': data.get('seriesType', 'anime'), 'id': 3, 'overview': 'x' * 5000}]
assert s.set_series_type([3], 'anime') == 'anime now: Ajin' and sent[-1] == ('/series/editor', {'seriesIds': [3], 'seriesType': 'anime'})
r = s.api('sonarr', 'PUT', '/series/editor', '{"seriesIds":[3]}', confirm=True)
assert r.startswith('PUT /series/editor: done, 1 record(s): Ajin') and 'xxxx' not in r
s.call = call3
sent.clear()
assert 'has seasons' in s.set_monitored('sonarr', [1], True, seasons=[8]) and not sent
assert '4 episodes' in s.set_monitored('sonarr', [1], True, seasons=[1])
assert sent[0][1]['monitored'] and [z['monitored'] for z in sent[0][1]['seasons']] == [True, False]

sent.clear(); box['t'] = dict(T)   # subtitles: setting on, import, setting back
W['q'] = [{'id': 7, 'title': 'T', 'downloadId': 'AB'}]
box['found'], box['free'] = [F('Show.S01E02.mkv')], 900e9
real = s.threading.Thread
class Now:
    def __init__(self, target, args, daemon): self.run = lambda: target(*args)
    def start(self): self.run()
s.threading.Thread = Now
assert 'started' in s.import_pack('ab', '1', subtitles=True, confirm=True)
s.threading.Thread = real
assert [x[0] for x in sent] == ['/config/mediamanagement/1', '/command', '/config/mediamanagement/1']
assert sent[0][1]['importExtraFiles'] and sent[0][1]['extraFileExtensions'] == 'nfo,srt' and W['mm'] == {'id': 1, 'importExtraFiles': False, 'extraFileExtensions': 'nfo'}
assert sent[1][1]['files'][0]['downloadId'] == 'AB' and not os.path.exists(s.EXTRAS)
sent.clear(); s.import_pack('ab', '1', seasons=[1], confirm=True)
assert 'downloadId' not in sent[0][1]['files'][0]

sent.clear(); M = lambda n, g: {**F(n), 'size': g * 1e9}   # movies
box['found'] = [M('a.mkv', 8), M('sample.mkv', 8), M('extra.mkv', 1)]
assert json.loads(s.import_movie('ab', 3))['plan']['left_out'] == 1 and not sent
s.import_movie('ab', 3, confirm=True)
assert sent[0][1]['importMode'] == 'copy' and sent[0][1]['files'][0]['path'].endswith('/a.mkv') and sent[0][1]['files'][0]['movieId'] == 3
sent.clear(); box['found'].append(M('b.mkv', 7))
assert 'unclear' in s.import_movie('ab', 3, confirm=True) and not sent
box['found'], REAL_RPC = [{**M('a.mkv', 8), 'languages': [{'name': 'Unknown'}]}], s.deluge_rpc   # its torrent already left Deluge
s.deluge_rpc = lambda *c: [{'x': {'name': 'still here'}}]
assert 'nothing done' in s.import_movie('', 3) and 'nothing done' in s.import_movie('ab', 3, name='a') and 'only the file' in s.import_movie('', 3, name='../a')
assert 'still in Deluge' in s.import_movie('', 3, name='still here', confirm=True) and not sent
W['movie']['originalLanguage'] = {'id': 8, 'name': 'Japanese'}
s.import_movie('', 3, name='a.mkv', confirm=True)
assert sent[0][1]['importMode'] == 'copy' and sent[0][1]['files'][0]['languages'] == [{'id': 8, 'name': 'Japanese'}] and 'downloadId' not in sent[0][1]['files'][0]
s.deluge_rpc = REAL_RPC; sent.clear()
W['movie']['hasFile'] = True
assert 'already has' in s.import_movie('ab', 3, confirm=True) and not sent

# seeding risks
t0 = {**T, 'trackers': tl, 'state': 'Seeding', 'stop_at_ratio': False, 'remove_at_ratio': False}
def risks(ratio, **k):
    W['ratio'] = ratio
    s.deluge_rpc = lambda *c: [{'stop_seed_at_ratio': True, 'stop_seed_ratio': 0.0}, {'ab': {**t0, **k}}]
    return len(s.seeding_risks())
assert [risks(10000), risks(None), risks(1), risks(10000, stop_at_ratio=True), risks(10000, state='Paused')] == [0, 3, 3, 1, 1]

# deluge_control: a protected torrent is never paused, alone or with the rest
state = {'ab': {**T, 'trackers': tl, 'state': 'Seeding'}, 'cd': {**T, 'name': 'pub', 'trackers': [{'url': 'http://public.example'}], 'state': 'Downloading', 'progress': 5}}
did = []
def crpc(*c):
    for x in c:
        if x[0].endswith('_torrents'): did.append(x)
    return [state for x in c]
s.deluge_rpc = crpc
assert 'left_seeding' in s.deluge_control('pause', 'ab') and not did
assert 'left_seeding' in s.deluge_control('pause_all') and did == [('core.pause_torrents', ['cd'])]
assert 'no such' in s.deluge_control('pause', 'zz') and 'must be' in s.deluge_control('limit', kb_s=0) and len(did) == 1
s.deluge_rpc = rpc

# delete_files
Z = {'eps': [{'id': n, 'seasonNumber': 1 + (n > 3), 'episodeNumber': n, 'hasFile': True, 'episodeFileId': f} for n, f in ((1, 10), (2, 11), (3, 11), (4, 12))], 'files': {10, 11, 12}}
def call4(app, path, data=None, method=None, timeout=0):
    if method == 'DELETE': sent.append((path, data)); Z['files'] -= set(data['episodeFileIds']); return None
    if data is not None: sent.append((path, data)); return None
    if path.startswith('/series/'): return {'id': 1, 'title': 'Show', 'monitored': True, 'seasons': [{'seasonNumber': 1, 'monitored': True}, {'seasonNumber': 2, 'monitored': True}]}
    if path.startswith('/episodefile'): return [{'id': f, 'size': 1e9, 'path': '/data/Show/%d.mkv' % f} for f in sorted(Z['files'])]
    if path.startswith('/episode'): return Z['eps']
    if path.startswith('/queue'): return {'records': []}
    raise AssertionError(path)
s.call, s.plex_rescan = call4, lambda app: None
sent.clear()
assert 'also hold S01E03' in s.delete_files('sonarr', 1, [1], [2], confirm=True) and not sent
assert 'has no season [9]' in s.delete_files('sonarr', 1, [9], confirm=True) and 'sonarr needs' in s.delete_files('sonarr', 1, confirm=True) and not sent
assert 'sonarr needs' in s.delete_files('sonarr', 1, [1, 2], [1], confirm=True) and not sent
assert json.loads(s.delete_files('sonarr', 1, [1]))['would_delete']['files'] == 2 and not sent
assert 'deleted' in json.loads(s.delete_files('sonarr', 1, [1], confirm=True)) and Z['files'] == {12}
assert [x[0] for x in sent] == ['/series/1', '/episode/monitor', '/episodefile/bulk'] and sent[-1][1] == {'episodeFileIds': [10, 11]}

# the change log: one line per tool call that changed something, keys hidden, nothing for reads
os.path.exists(s.CHANGES) and os.remove(s.CHANGES)
def doer(x): s.changed('sonarr PUT /x?apikey=abcdef123'); return 'did ' + x
s.tool()(doer); asyncio.run(s.mcp.call_tool('doer', {'x': 'it'}))
line = json.loads(open(s.CHANGES).read())
assert line['tool'] == 'doer' and line['result'] == 'did it' and 'abcdef' not in str(line) and 'doer' in s.changes()
os.remove(s.CHANGES)

# from the second review
c = [{'title': 'Star Fleet', 'year': 1980}]
s.call = lambda app, path, *a, **k: c if '/lookup' in path else (_ for _ in ()).throw(AssertionError(path))
for app in ('radarr', 'sonarr'):
    assert 'nothing_added' in s.add(app, 'X: nonsense')      # an early colon is not an id
for body in ({'importMode': 'move'}, {'ImportMode': 'Move'}, {'IMPORTMODE': 1}):
    try: s.guard_removal('sonarr', 'POST', '/command', body); raise SystemExit('allowed %s' % body)
    except RuntimeError: pass
s.guard_removal('sonarr', 'POST', '/command', {'importMode': 'copy'}); s.guard_removal('sonarr', 'POST', '/command', {'name': 'SeasonSearch'})
assert not s.cleanup_safe({**T, 'trackers': tl, 'stop_at_ratio': True}) and s.cleanup_safe({**T, 'trackers': tl}) and s.cleanup_safe({**T, 'stop_at_ratio': True})
for x in (json.dumps({'password': 'hunter2'}), json.dumps(json.dumps({'apiKey': 'hunter2'})), 'a?token=hunter2'): assert 'hunter2' not in s.scrub(x), x
assert s.scrub('{"title": "The Password", "n": 1}') == '{"title": "The Password", "n": 1}'

# Sonarr's late add options undo the chosen seasons once; it is put right, and said if it never holds
late = {'eps': [{'id': n, 'seasonNumber': n, 'monitored': False} for n in (1, 2)], 'undo': 1}
def call5(app, path, data=None, method=None, timeout=0):
    if path == '/episode/monitor':
        for e in late['eps']:
            if e['id'] in data['episodeIds']: e['monitored'] = data['monitored']
        if late['undo'] > 0:
            late['undo'] -= 1
            for e in late['eps']: e['monitored'] = False
        return None
    if data is not None: return None
    return late['eps'] if path.startswith('/episode') else {'id': 1, 'seasons': [{'seasonNumber': 1}, {'seasonNumber': 2}]}
s.call = call5
assert 'monitoring only season 2 (1 ep' in s.only_seasons(1, [2], False)
late.update(undo=99)
for e in late['eps']: e['monitored'] = False
assert 'NOT CONFIRMED' in s.only_seasons(1, [2], False)

# a failed settings change does not lock out the next subtitle import
W.update(mm={'id': 1, 'importExtraFiles': False, 'extraFileExtensions': ''}, fail=1)
def call6(app, path, data=None, method=None, timeout=0):
    if data is not None and W['fail']: W['fail'] = 0; raise RuntimeError('HTTP 503')
    if data is not None: W['mm'] = dict(data); return None
    return dict(W['mm'])
s.call, s.threading.Thread = call6, Now
try: s.extras_on(); raise SystemExit('no error')
except RuntimeError: assert not os.path.exists(s.EXTRAS)
assert s.extras_on() and W['mm']['importExtraFiles'] and os.path.exists(s.EXTRAS)
s.extras_back(0); s.threading.Thread = real
assert not W['mm']['importExtraFiles'] and not os.path.exists(s.EXTRAS)

# a poster number means the poster on the sheet that was shown, even if Plex reorders its list
import shutil
order = [['a', 'b'], ['b', 'a'], ['b', 'c']]
s.plex = lambda path, method='GET': {'Metadata': [{'ratingKey': x, 'key': x, 'thumb': x} for x in order[0]]} if path.endswith('/posters') else {'Metadata': [{'title': 'M', 'year': 1, 'type': 'movie', 'thumb': 't'}]}
assert 'draw the sheet first' in s.set_poster(987654321, 0, confirm=True)
s.plex_bytes, runner, s.subprocess.run = lambda p: b'x', s.subprocess.run, lambda *a, **k: None
s.set_poster(987654321); s.subprocess.run = runner
keys = lambda: [x for x in os.listdir(tempfile.gettempdir()) if x.startswith('posters-987654321-')]
order.pop(0)
assert json.load(open(os.path.join(tempfile.gettempdir(), keys()[0], 'keys.json'))) == ['a', 'b']
assert 'would set candidate 0' in s.set_poster(987654321, 0)
order.pop(0)
assert 'no longer offers' in s.set_poster(987654321, 0, confirm=True)
shutil.rmtree(os.path.join(tempfile.gettempdir(), keys()[0]))
# rename_files: preview, only known ids, never onto another file's name
R = {'prev': [{'episodeFileId': 1, 'existingPath': 'S1/x.mkv', 'newPath': 'S1/A.mkv'}, {'episodeFileId': 2, 'existingPath': 'S1/y.mkv', 'newPath': 'S1/B.mkv'}],
     'files': [{'id': 1, 'path': '/data/Show/S1/x.mkv'}, {'id': 2, 'path': '/data/Show/S1/y.mkv'}], 'sent': []}
def call7(app, path, data=None, method=None, timeout=0):
    if data is not None: R['sent'].append(data); R['prev'] = [r for r in R['prev'] if r['episodeFileId'] not in data['files']]; return {'id': 5}
    if path.startswith('/rename'): return list(R['prev'])
    if path.startswith('/command'): return {'status': 'completed'}
    return R['files'] if path.startswith('/episodefile') else {'title': 'Show', 'path': '/data/Show'}
s.call, s.plex_rescan = call7, lambda *a: ''
assert 'would_rename' in s.rename_files('sonarr', 1) and 'no rename is due' in s.rename_files('sonarr', 1, file_ids=[9], confirm=True) and not R['sent']
r = json.loads(s.rename_files('sonarr', 1, file_ids=[1], confirm=True))
assert R['sent'] == [{'name': 'RenameFiles', 'seriesId': 1, 'files': [1]}] and len(r['renamed']) == 1 and not r['NOT_renamed'], r
R['files'].append({'id': 3, 'path': '/data/Show/S1/b.MKV'})
assert 'refused' in s.rename_files('sonarr', 1, confirm=True) and len(R['sent']) == 1

# change_movie: keeps the files and the folder, never searches, puts the old entry back when the new one fails
def movies(fail=False, have=(), busy=False, finds=True):
    M = {'sent': [], 'fail': fail}
    old = {'id': 84, 'title': 'D', 'year': 1978, 'tmdbId': 1, 'hasFile': True, 'path': '/data/D (2022)', 'qualityProfileId': 3, 'monitored': True, 'minimumAvailability': 'announced', 'tags': [],
           'movieFile': {'path': '/data/D (2022)/D.mp4', 'size': 2e9, 'quality': {}, 'languages': []}}
    def c(app, path, data=None, method=None, timeout=0):
        if method == 'DELETE' or data is not None:
            M['sent'].append((method or 'POST', path, data))
            if path == '/movie' and data['tmdbId'] == 2 and M['fail']:
                if M['fail'] == 'slow': M['late'] = True
                raise (TimeoutError('timed out') if M['fail'] == 'slow' else RuntimeError('HTTP 400'))
            if path == '/movie' and M['fail'] == 'both': raise RuntimeError('HTTP 503')
            return {'id': 90}
        if path.startswith('/queue'): return {'records': [{'movieId': 84}] if busy else []}
        if path.startswith('/movie/lookup'): return {'title': 'D', 'year': 2022, 'tmdbId': 2}
        if path == '/movie': return [old, *({'tmdbId': x} for x in have), *([{'id': 90, 'tmdbId': 2}] if M.get('late') else [])]
        if path == '/movie/84': return old
        if path == '/movie/90': return {'id': 90, **({'hasFile': True, 'movieFile': {'path': M.get('links', '/data/D (2022)/D.mp4')}} if finds or any(x[1] == '/command' for x in M['sent']) else {'hasFile': False})}
        if path.startswith('/manualimport'): return [{'path': '/data/D (2022)/D.mp4'}]
        if path.startswith('/command'): return {'status': 'completed'}
        raise AssertionError(path)
    s.call = c
    return M
for k in ({'have': (2,)}, {'busy': True}):
    M = movies(**k); assert s.change_movie(84, 2, True).startswith('refused') and not M['sent']
M = movies(); assert 'plan' in s.change_movie(84, 2) and not M['sent']
assert '"changed"' in s.change_movie(84, 2, True) and len(M['sent']) == 2
assert 'deleteFiles=false' in M['sent'][0][1]
d = M['sent'][1][2]; assert (d['path'], d['tmdbId'], d['qualityProfileId'], d['addOptions']) == ('/data/D (2022)', 2, 3, {'searchForMovie': False}) and 'id' not in d
M = movies(finds=False); assert '"changed"' in s.change_movie(84, 2, True) and M['sent'][2][2]['importMode'] == 'auto'
M = movies(fail=True)
try: s.change_movie(84, 2, True); raise SystemExit('no error')
except RuntimeError as e: assert 'put back' in str(e)
assert M['sent'][-1][2]['tmdbId'] == 1 and M['sent'][-1][2]['path'] == '/data/D (2022)'

# folder: archives are counted, not listed
s.call = lambda *a, **k: {'directories': [{'name': 'Sample'}], 'files': [{'name': 'a.r%02d' % n, 'extension': '.r%02d' % n, 'size': 1e9} for n in range(3)] + [{'name': 'a.mkv', 'extension': '.mkv', 'size': 1e9}]}
r = json.loads(s.folder('sonarr', '/data/X')); assert r['files']['.rar parts'] == {'files': 3, 'gb': 3.0, 'names': ['a.r00']} and r['files']['.mkv']['names'] == ['a.mkv']

# profiles: a grab made after the file was added did not bring the file
def call8(app, path, data=None, method=None, timeout=0):
    if path == '/movie': return [{'id': 1, 'title': 'M', 'year': 2003, 'qualityProfileId': 1, 'movieFile': {'path': '/data/M/M.iso', 'size': 9e10, 'dateAdded': '2024-09-02T19:51:00Z', 'quality': {'quality': {'name': 'BR-DISK'}}}}]
    if path == '/qualityprofile': return [{'id': 1, 'name': 'P', 'upgradeAllowed': False, 'items': [{'allowed': True, 'quality': {'name': 'BR-DISK'}}, {'allowed': False, 'quality': {'name': 'DVD-R'}}]}]
    return [{'eventType': 'grabbed', 'date': H['at']}]
s.call = call8
for at, word in (('2026-12-20T06:11:00Z', 'no download'), ('2024-09-01T00:00:00Z', 'downloaded by')):
    H = {'at': at}; r = json.loads(s.profiles('radarr'))['radarr']
    assert r['disc_images_in_library'][0]['came_in'].startswith(word) and r['profiles'][0]['lets_disc_images_in'] == ['BR-DISK']

# api fields: nested, through lists, paged, and a wrong name is said; output is compact
M = {'id': 1, 'title': 'M', 'movieFile': {'quality': {'quality': {'name': 'HD'}}}, 'tags': [{'n': 1}, {'n': 2}]}
assert s.only(M, 'id, movieFile.quality.quality.name,tags.n') == {'id': 1, 'movieFile.quality.quality.name': 'HD', 'tags.n': [1, 2]}
assert s.only({'totalRecords': 9, 'records': [M]}, 'title') == {'totalRecords': 9, 'records': [{'title': 'M'}]} and s.only([], 'x') == []
r = s.only([M, {'id': 2}], 'id,titel'); assert r['no_such_field_or_empty'] == ['titel'] and 'title' in r['it_has'] and r['result'] == [{'id': 1}, {'id': 2}]
assert s.only({'id': 1, 'hasFile': False}, 'hasFile') == {'hasFile': False}
s.call = lambda *a, **k: [M]
assert s.api('radarr', 'GET', '/movie', fields='id') == '[{"id":1}]'

# a show Plex knows under TVDB's other id is found by title and year, but never when two match
two = [{'ratingKey': '1', 'title': 'Love is Blind', 'year': 2020, 'Guid': [{'id': 'tvdb://9'}]}]
s.plex = lambda path, method='GET': {'Metadata': [{'ratingKey': '5', 'parentIndex': 1, 'index': 2}] if 'allLeaves' in path else two}
s.plex_subs = lambda eps: {'5': ['eng']}
assert s.plex_episode_subs(7, None, 'Love Is Blind', 2020) == {(1, 2): ['eng']} and s.plex_episode_subs(7, None, 'Love Is Blind', 2022) == {} == s.plex_episode_subs(7)
two.append(dict(two[0], ratingKey='2')); assert s.plex_episode_subs(7, None, 'Love Is Blind', 2020) == {}

# queue: one entry per download; trouble with any episode is shown
Q = lambda n, st='ok', msg='': {'id': n, 'title': 'Pack', 'size': 100, 'sizeleft': 50, 'downloadId': 'H', 'seriesId': 1, 'episodeId': n, 'trackedDownloadStatus': st, 'trackedDownloadState': 'downloading', 'statusMessages': [{'title': 't', 'messages': [msg]}] if msg else []}
s.queue_of = lambda app, extra='': [Q(1), Q(2, 'warning', 'bad one'), {**Q(3), 'downloadId': 'K'}]
q = json.loads(s.queue('sonarr'))['sonarr']
assert len(q) == 2 and q[0]['episodes'] == 2 and q[0]['status'] == 'warning' and 'bad one' in q[0]['msg'] and q[1]['episodeId'] == 3 and 'path' not in q[0], q
assert len(json.loads(s.queue('sonarr', True))['sonarr']) == 1

# releases and grab: short numbers lead to the right release, other titles are left out but counted
L = lambda g, rej=(), seeds=1: {'title': g, 'guid': 'magnet:' + g, 'indexerId': 4, 'size': 1e9, 'seeders': seeds, 'quality': {'quality': {'name': 'HD'}}, 'rejected': bool(rej), 'rejections': list(rej)}
G = []
def call9(app, path, data=None, method=None, timeout=0):
    if data is not None: G.append(data); return None
    return [L('A', seeds=5), L('B', ['Unknown Series'], 9), L('C', ['Existing file meets cutoff'], 3)]
s.call = call9
r = json.loads(s.releases('sonarr', 1)); assert [x['title'] for x in r['releases']] == ['A', 'C'] and r['read_as_other_titles'].startswith('1 ') and 'guid' not in r['releases'][0]
one = json.loads(s.releases('sonarr', 1, top=1)); assert len(one['releases']) == 1 and one['read_as_other_titles'].startswith('1 ')
assert len(json.loads(s.releases('sonarr', 1, other_titles=True))['releases']) == 3 == len(json.loads(s.releases('lidarr', 1))['releases'])
n = r['releases'][1]['release']
assert s.grab('sonarr', release=n).startswith('C: grabbed') and G == [{'guid': 'magnet:C', 'indexerId': 4}]
for bad in (s.grab('radarr', release=n), s.grab('sonarr', release='zzz1'), s.grab('sonarr'), s.grab('sonarr', 'g', 1, release=n)): assert bad.startswith('not grabbed'), bad
assert len(G) == 1

# from the third review
M = movies(fail='slow'); assert '"changed"' in s.change_movie(84, 2, True) and len(M['sent']) == 2      # added after all: nothing put back
M = movies(fail='both')
try: s.change_movie(84, 2, True); raise SystemExit('no error')
except RuntimeError as e: assert 'no entry for /data/D (2022)' in str(e)
M = movies(); M['links'] = '/data/D (2022)/other.mkv'; assert 'NOT LINKED' in s.change_movie(84, 2, True)
R['files'].pop(); R['prev'] = [{'episodeFileId': 2, 'existingPath': 'S1/y.mkv', 'newPath': 'S1/B.mkv'}]; R['sent'].clear()
s.call = call7; assert s.rename_files('sonarr', 1, file_ids=[], confirm=True) == 'nothing to rename' and not R['sent']
s.finished, keep = (lambda *a: 'started'), s.finished
assert 'still_running' in s.rename_files('sonarr', 1, confirm=True); s.finished = keep
assert 'hunter2' not in s.scrub('{"fields.apiKey":"hunter2"}')
S = {'title': 'Love is Blind', 'year': 2020, 'tvdbId': 7}
assert s.same_show(S, {'title': 'Love Is Blind', 'year': 2020}) and not s.same_show(S, {'title': 'Love Is Blind', 'year': 2022}) and not s.same_show(S, {})
assert s.is_sample('/d/X/Sample/x.mkv', 6e7) and s.is_sample('/d/x-sample.mkv', 6e7) and not s.is_sample('/d/Show - S01E01 - Free Sample.mkv', 1e9) and not s.is_sample('/d/Sampled.mkv', 6e7)
s.queue_of = lambda app, extra='': [{**Q(1), 'albumId': 5}, {**Q(2), 'albumId': 4}]
assert json.loads(s.queue('lidarr'))['lidarr'][0]['albumIds'] == [4, 5]

# plex_playback: received plenty but never started is the player; nothing received is the network
TL = lambda sec, key, st, t: 'Dec 20, 2026 01:48:%02d.1 [1] DEBUG - Request: [9.9.9.9:%d (WAN)] GET /:/timeline?ratingKey=%s&state=%s&time=%d (2 live)' % (sec, 1000 + sec, key, st, t)
REP = lambda end, key: '<SessionReport version="2" startTimestamp="Dec 20, 2026 01:48:02.4" key="/library/metadata/%s"><Player device="OSX" platform="Firefox" /><Variant sourceVideoCodec="hevc" videoDecision="copy" videoCodec="hevc"/><Segment startOffset="0" endOffset="%d"><Download startTime="1" endTime="2" complete="1" fileType="video" /></Segment></SessionReport>' % (key, end)
def played(end): 
    s.plex_logs = lambda: {'Plex Media Server.1.log': TL(0, 6, 'playing', 0).replace('Dec 20', 'Dec 19'), 'Plex Media Server.log': chr(10).join([TL(1, 7, 'playing', 0), TL(3, 7, 'buffering', 0), TL(13, 7, 'stopped', 0), TL(14, 8, 'playing', 0), TL(24, 8, 'playing', 9000)]), 'Plex Transcoder Statistics.log': REP(end, 7)}
    s.plex = lambda path, method='GET': {'Metadata': [{'ratingKey': '7', 'title': 'Ep', 'grandparentTitle': 'Show'}]}
    return json.loads(s.plex_playback())
a = played(93000); assert [x['verdict'][:6] for x in a] == ['played', 'never ', 'opened'] and 'cannot decode' in a[1]['verdict'] and a[1]['title'] == 'Show - Ep' and a[1]['player'] == 'Firefox on OSX' and a[0]['reached_s'] == 9
assert 'network or server' in played(2000)[1]['verdict']

# two players at one address are kept apart, and one left hanging is not counted as a hundred stalls
T2 = lambda sec, item, st, t: TL(sec, 7, st, t).replace('&state', '&playQueueItemID=%d&state' % item)
s.plex_logs = lambda: {'Plex Media Server.log': chr(10).join([T2(1, 1, 'playing', 0), T2(5, 1, 'buffering', 211000), T2(6, 2, 'playing', 211000)] + [x for n in range(10, 50, 2) for x in (T2(n, 1, 'buffering', 211000), T2(n + 1, 2, 'playing', 211000 + n * 1000))])}
a = json.loads(s.plex_playback()); assert len(a) == 2 and a[0]['verdict'] == 'played' and a[1]['verdict'].startswith('stopped loading at 3:31'), a

# a season's subtitles: only episodes without any, only a subtitle naming that episode, never SDH or forced
Z = {'subs': {'1': ['eng'], '2': [], '3': []}, 'put': []}
def plex10(path, method='GET'):
    if method == 'PUT': Z['put'].append(path); Z['subs'][path.split('/')[3]] = ['eng']; return None
    if path.endswith('/allLeaves'): return {'Metadata': [{'ratingKey': str(n), 'parentIndex': 1, 'index': n} for n in (1, 2, 3)]}
    if '/subtitles' in path: return {'Stream': [{'key': 'a', 'title': 'S.S01E02.HI', 'hearingImpaired': True, 'score': 9}, {'key': 'b', 'title': 'S.S01E02.WEB', 'score': 5}, {'key': 'c', 'title': 'S.S01E04', 'score': 99}]}
    return {'Metadata': [{'ratingKey': '9', 'type': 'show', 'title': 'S'}]}
s.plex, s.plex_subs = plex10, lambda eps: dict(Z['subs'])
a = json.loads(s.plex_subtitles(9, season=1)); assert a['found'] == {'E02': 'S.S01E02.WEB'} and a['nothing_suitable'] == ['E03'] and a['have_already'] == 1 and not Z['put'], a
a = json.loads(s.plex_subtitles(9, season=1, confirm=True)); assert a['added'] == 1 and len(Z['put']) == 1 and 'key=b' in Z['put'][0] and 'NOT_added' not in a, a
# from the fifth review
G = lambda body: s.guard_removal('sonarr', 'POST', '/command', body)
for body in ({'name': 'DownloadedEpisodesScan', 'path': '/finished/x'}, {'name': 'DownloadedMoviesScan', 'importMode': 'auto'},
             {'name': 'ManualImport', 'files': [{'path': '/finished/x/a.mkv'}]}, {'name': 'ManualImport', 'importMode': 'auto', 'files': [{'path': '/downloads/a.mkv'}]},
             {'name': 'ManualImport', 'importMode': 'auto', 'files': []}, {'name': 'manualimport', 'importMode': 'auto', 'files': [{'path': '/data/M/a.mkv'}, {}]}):
    try: G(body); raise SystemExit('allowed %s' % body)
    except RuntimeError: pass
G({'name': 'ManualImport', 'importMode': 'auto', 'files': [{'path': '/data/Movie (2022)/a.mkv'}]}); G({'name': 'ManualImport', 'importMode': 'copy', 'files': [{'path': '/finished/a.mkv'}]})
G({'name': 'RescanMovie', 'movieId': 1})
for bad in ('/./queue/12?removeFromClient=true', '/%71ueue/12', '//queue/12', '/a/../queue/12', 'queue/12'):
    try: REAL_CALL('radarr', bad, method='DELETE'); raise SystemExit('sent %s' % bad)
    except ValueError: pass
assert 'app must be' in s.set_monitored('Radarr', [1], False) and 'app must be' in s.set_monitored('movies', [1], False)
# plex_item: a title that is a number
s.plex = lambda path, *a, **k: (_ for _ in ()).throw(RuntimeError('HTTP 404')) if path.startswith('/library/metadata/1917') else {'Metadata': [
    {'ratingKey': '5', 'title': '1917', 'type': 'movie', 'year': 2019, 'Media': []}, {'ratingKey': '6', 'title': '19170', 'type': 'movie', 'Media': []}] if 'sections/1/' in path or '/metadata/5' in path else []}
r = s.plex_item('1917'); assert '2019' in r and '19170' not in r, r
# deluge_remove: a pack only partly imported
vid = lambda n: {'path': 'P/P.S01E0%d.mkv' % n, 'size': 1e9}
s.deluge_rpc = lambda *c: [{'files': [vid(1), vid(2), vid(3)]} if x[0] == 'core.get_torrent_status' else {'ab': dict(T)} for x in c]
s.torrent_data = lambda h: dict(T)
imp = lambda n: {'id': n, 'downloadId': 'AB', 'eventType': 'downloadFolderImported', 'data': {'droppedPath': '/finished/P/%d.mkv' % n}}
s.call = lambda app, path, *a, **k: {'records': [imp(1)] if app == 'sonarr' else []}
assert 'only 1 of its 3' in s.deluge_remove('ab', True)
s.call = lambda app, path, *a, **k: {'records': [imp(1), imp(2), imp(3)] if app == 'sonarr' else []}
assert 'would_remove' in s.deluge_remove('ab')
# grab_best grabs what it showed
R = lambda g, gb: {'guid': g, 'indexerId': 1, 'title': g, 'size': gb * 1e9, 'seeders': 5, 'quality': {'quality': {'name': 'WEBDL-1080p'}}, 'indexer': 'x'}
pick = {'r': R('a', 8)}; posted = []
s.picks.movie = lambda rel: pick['r']
s.call = lambda app, path, data=None, **k: posted.append(data) if data else [pick['r']]
assert 'would_grab' in s.grab_best('radarr', 84)
pick['r'] = R('b', 14)
assert 'changed since' in s.grab_best('radarr', 84, confirm=True) and not posted
assert 'grabbed' in s.grab_best('radarr', 84, confirm=True) and posted[0]['guid'] == 'b'
# grab: one movie with an override sends shouldOverride
s.FOUND['zz1'] = {'app': 'radarr', 'guid': 'g1', 'indexerId': 2, 'title': 'T', 'quality': {'q': 1}, 'languages': [{'name': 'English'}]}
posted.clear(); s.grab('radarr', release='zz1', override_id=84)
assert posted[0]['shouldOverride'] is True and posted[0]['movieId'] == 84 and posted[0]['quality'] == {'q': 1}, posted
# the extras file is written whole
s.EXTRAS = tempfile.mktemp(); s.save_extras({'a': 1}); assert json.load(open(s.EXTRAS)) == {'a': 1} and not os.path.exists(s.EXTRAS + '.tmp'); os.remove(s.EXTRAS)
assert s.ratio_stop({'stop_at_ratio': True, 'stop_ratio': 2.0}) and not s.ratio_stop({'stop_at_ratio': True, 'stop_ratio': 10000.0})
assert s.ratio_stop({'remove_at_ratio': True}) and not s.ratio_stop({'stop_at_ratio': False, 'remove_at_ratio': False})
D = 86400
TLT = {'trackers': [{'url': 'https://strict-tracker.example/a'}], 'seeding_time': 11 * D, 'total_uploaded': 5e9}
assert s.seed_protection({**TLT, 'time_since_upload': 3 * D})                       # uploaded recently: kept
assert not s.seed_protection({**TLT, 'time_since_upload': 11 * D})                  # 10+ days seeded, 10+ days idle: may go
assert s.seed_protection({**TLT, 'seeding_time': 9 * D, 'time_since_upload': 11 * D})   # under 10 days seeded: kept
assert s.seed_protection({**TLT, 'time_since_upload': -1}) and s.seed_protection(dict(TLT))   # unknown idle time: kept
assert not s.seed_protection({**TLT, 'total_uploaded': 0})                           # never uploaded after 10 days: may go
assert not s.seed_protection({**TLT, 'total_uploaded': 4e6, 'time_since_upload': D})   # an upload that rounds to 0.00 GB counts as none
assert s.seed_protection({**TLT, 'total_uploaded': 6e6, 'time_since_upload': D})       # 0.01 GB is an upload
assert s.seed_protection({**TLT, 'total_uploaded': 4e6, 'seeding_time': 9 * D})        # and never before 10 days
# the seeding rule follows the settings; a private torrent is covered even when no tracker is listed
s.SEED_TRACKERS[:] = []
pub = {**TLT, 'time_since_upload': 0}
assert s.seed_protection({**pub, 'private': True}) and not s.seed_protection({**pub, 'private': False}) and not s.strict('anything')
# an import that moves is only for files in the library itself, never the download folders, wherever those are
s.DOWNLOADS = '/data/torrents'
for path, good in (('/data/M/a.mkv', 1), ('/data/torrents/a.mkv', 0), ('/data/../finished/a.mkv', 0), ('/elsewhere/a.mkv', 0)):
    try: G({'name': 'ManualImport', 'importMode': 'auto', 'files': [{'path': path}]}); assert good, path
    except RuntimeError: assert not good, path
# paths translate between an app and Plex by the settings
s.ROOTS['sonarr'], s.PLEX_ROOTS['sonarr'] = '/tv/', '/media/shows/'
assert s.in_plex('sonarr', '/tv/Show/a.mkv') == '/media/shows/Show/a.mkv' and s.in_plex('sonarr', '/other/a.mkv') == '/other/a.mkv'
# a release only Jackett lists goes to Deluge; never one from a tracker under the seeding rule, and the link stays hidden
OLD = (s.jackett_rows, s.deluge_rpc, list(s.SEED_TRACKERS)); SENT = []
s.SEED_TRACKERS[:] = ['strictone']
s.jackett_rows = lambda q, *a: [{'title': 'A', 'seeders': 9, 'indexer': 'Strict One', 'link': 'magnet:?x=1'}, {'title': 'A', 'seeders': 5, 'indexer': 'Open', 'link': 'magnet:?x=2'},
                                {'title': 'B', 'seeders': 9, 'indexer': 'Strict One', 'link': 'magnet:?x=3'}]
s.deluge_rpc = lambda *c: SENT.append(c[0]) or ['hash1']
assert 'would_add' in s.jackett_grab('q', 'A') and not SENT and 'magnet' not in s.jackett_grab('q', 'A') + s.jackett_search('q')
assert 'refused' in s.jackett_grab('q', 'B', True) and 'no result' in s.jackett_grab('q', 'C', True) and not SENT
assert 'hash1' in s.jackett_grab('q', 'A', True) and SENT == [('core.add_torrent_magnet', 'magnet:?x=2', {})]
s.jackett_rows, s.deluge_rpc = OLD[:2]; s.SEED_TRACKERS[:] = OLD[2]
# which tracks to play: original audio, full English subtitles
ST = [{'id': 1, 'streamType': 2, 'languageCode': 'eng', 'channels': 6, 'selected': True}, {'id': 2, 'streamType': 2, 'languageCode': 'jpn', 'channels': 2, 'title': 'Commentary'},
      {'id': 3, 'streamType': 2, 'languageCode': 'jpn', 'channels': 2}, {'id': 4, 'streamType': 3, 'languageCode': 'eng', 'title': 'Signs & Songs'},
      {'id': 5, 'streamType': 3, 'languageCode': 'eng', 'title': 'SDH'}, {'id': 6, 'streamType': 3, 'languageCode': 'eng'}]
assert [x['id'] for x in s.best_tracks(ST, {'jpn'})] == [3, 6]
assert s.best_tracks(ST[:2] + ST[3:4], {'jpn'}) == (None, None)
# a label Plex does not know ('jap') leaves languageCode empty and is only in the tag
JAP = [{'id': 1, 'streamType': 2, 'languageCode': '', 'languageTag': 'jap'}, {'id': 2, 'streamType': 3, 'languageCode': 'eng'}]
assert [x['id'] for x in s.best_tracks(JAP, {'jpn', 'jap'})] == [1, 2] and s.best_tracks(JAP, {'kor'})[0] is None
# a film mostly in another language than the one listed
assert s.spoken({'tmdbId': 110415, 'originalLanguage': {'name': 'Korean'}}) == 'English' and s.spoken({'tmdbId': 1, 'originalLanguage': {'name': 'Korean'}}) == 'Korean'
# a torrent imported without a record: every video needs its own library file of the same size
V = [{'path': 'a.mkv', 'size': 10}, {'path': 'b.mkv', 'size': 10}, {'path': 'c.mkv', 'size': 12}]
assert s.unmatched(V, [10, 10, 12, 99]) == [] and s.unmatched(V, [10, 12]) == ['b.mkv'] and s.unmatched(V, []) == ['a.mkv', 'b.mkv', 'c.mkv']
assert s.unmatched([{'path': 'z', 'size': 0}], [0]) == ['z']
assert s.CREDITLESS.search('Show - NCOP1 -.mkv') and s.CREDITLESS.search('NCED.mkv') and not s.CREDITLESS.search('Show - S01E01 - Sync Operation.mkv')
PUTS, OLD = [], (s.plex, s.call, dict(s.SECTIONS))
s.SECTIONS['movie'] = '1'
s.call = lambda app, path, *a, **k: [{'tmdbId': 7, 'originalLanguage': {'name': 'Japanese'}}]
def tracks_plex(path, method='GET'):
    if method == 'PUT': PUTS.append(path); [x.update(selected=x['id'] in (3, 6)) for x in ST]; return None
    return {'Metadata': [{'ratingKey': '9', 'title': 'Film', 'year': 2000, 'Guid': [{'id': 'tmdb://7'}], 'Media': [{'Part': [{'id': 44, 'Stream': ST}]}]}]}
s.plex = tracks_plex
r = json.loads(s.plex_tracks()); assert [x['plex_id'] for x in r['fixable']] == ['9'] and not r['lacking'] and not PUTS
r = json.loads(s.plex_tracks(confirm=True)); assert r['fixed'][0]['set'] == 'done' and PUTS == ['/library/parts/44?audioStreamID=3&subtitleStreamID=6&allParts=1']
assert json.loads(s.plex_tracks()) == {'right_already': 1, 'fixable': [], 'lacking': []}
s.plex, s.call = OLD[:2]; s.SECTIONS.clear(); s.SECTIONS.update(OLD[2])
# who is watching now, and names in the history
REAL_PLEX, SESS = s.plex, {'Metadata': [{'grandparentTitle': 'Show', 'title': 'Pilot', 'type': 'episode', 'viewOffset': 600000, 'duration': 2700000,
    'User': {'title': 'ann'}, 'Player': {'state': 'paused', 'title': 'TV', 'product': 'Plex Web', 'local': True, 'address': '192.0.2.7'},
    'TranscodeSession': {'videoDecision': 'transcode'}}]}
s.plex = lambda path, method='GET': (SESS if path == '/status/sessions' else {'Account': [{'id': 1, 'name': 'ann'}]} if path == '/accounts'
    else {'Metadata': [{'viewedAt': 0, 'title': 'Film', 'accountID': 1}, {'viewedAt': 0, 'title': 'Film', 'accountID': 9}]})
now = json.loads(s.plex_now())[0]
assert (now['who'], now['title'], now['minute'], now['state'], now['video']) == ('ann', 'Show - Pilot', '10 of 45', 'paused', 'converted') and '192.0.2.7' not in str(now)
assert [h['who'] for h in json.loads(s.plex_history())] == ['ann', 9]
SESS = {}; assert 'nobody' in s.plex_now()
s.plex = REAL_PLEX
# directors: films without a file count, only the owner's plays do
OLD = (s.plex, s.call, dict(s.SECTIONS)); s.SECTIONS['movie'] = '1'
FILMS = [{'id': i, 'title': 'F%d' % i, 'year': 2000 + i, 'tmdbId': i, 'hasFile': i != 3} for i in (1, 2, 3, 4)]
s.call = lambda app, path, *a, **k: FILMS if path == '/movie' else [] if path.endswith('=4') else [{'job': 'Director', 'personTmdbId': 5, 'personName': 'Ann Lee'},
    {'job': 'Writer', 'personTmdbId': 6, 'personName': 'Bo'}]
s.plex = lambda path, method='GET': {'Metadata': [{'type': 'movie', 'accountID': 1, 'title': 'F3'}, {'type': 'movie', 'accountID': 2, 'title': 'F2', 'ratingKey': '22'}]
    if 'history' in path else [{'ratingKey': '11', 'viewCount': 1, 'Guid': [{'id': 'tmdb://1'}]}, {'ratingKey': '22', 'Guid': [{'id': 'tmdb://2'}]}]}
r = json.loads(s.directors())
assert r['without_a_director'] == 1 and r['directors'] == [{'director': 'Ann Lee', 'films': 3, 'watched': 2, 'titles': ['F1 (2001), watched', 'F2 (2002)', 'F3 (2003), watched, no file']}]
assert not json.loads(s.directors(4))['directors'] and json.loads(s.directors(4, 'ann'))['directors']
s.plex, s.call = OLD[:2]; s.SECTIONS.clear(); s.SECTIONS.update(OLD[2])
# fakes: an archive or a program in place of the video, and imports far too short
F = lambda *fs: s.fake_files([{'path': p, 'size': z} for p, z in fs])
assert 'archive' in F(('x/x.zip', 81), ('x/readme/readme.mkv', 29)) and 'program' in F(('x/x.mkv', 900), ('x/play.exe', 1))
assert not F(('x/x.mkv', 900), ('x/subs.zip', 1)) and not F(('x/x.rar', 50), ('x/x.r00', 50)) and not F(('x.mkv', 9)) and not F()
assert s.minutes('5:27') == 5.45 and s.minutes('1:02:00') == 62 and s.minutes(None) == s.minutes('odd') == 0
OLD = (s.queue_of, s.deluge_rpc, s.call)
s.queue_of = lambda app, extra='': [{'id': 1, 'downloadId': 'AB', 'protocol': 'torrent', 'title': 'T'}] * 2 if app == 'sonarr' else []
s.deluge_rpc = lambda *c: [{'files': [{'path': 'a.zip', 'size': 9}]}]
EPS = {1: '5:27', 2: '21:30'}
def fake_call(app, path, *a, **k):
    if 'since' in path: return [{'episodeId': i} for i in (1, 1, 2, 3)] if app == 'sonarr' else []
    i = int(path.rsplit('/', 1)[1])
    if i == 3: raise RuntimeError('sonarr 404')
    return {'hasFile': True, 'runtime': 21, 'seasonNumber': 6, 'episodeNumber': i, 'series': {'title': 'Show'}, 'episodeFile': {'relativePath': 'f', 'mediaInfo': {'runTime': EPS[i]}}}
s.call = fake_call
r = json.loads(s.fakes()); assert len(r['queue']) == 1 and [x['title'] for x in r['imported']] == ['Show S06E01']
s.queue_of, s.deluge_rpc, s.call = OLD
# a service that is not set up says so
del s.APPS['lidarr']
try: REAL_CALL('lidarr', '/artist'); raise SystemExit('no error')
except RuntimeError as e: assert 'LIDARR_URL' in str(e)
print('all passed')
