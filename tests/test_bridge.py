#!/usr/bin/env python3
"""Test offline del bridge: finto Lyrion (FakeSock sui frame), finto ffmpeg
(subprocess reale con script locale) e finto consumer go2rtc (GET live.wav).

Tutto su 127.0.0.1; nessun contatto con Lyrion/go2rtc veri.
Esecuzione: python3 -m unittest discover -s tests -v
"""
import array
import io
import itertools
import json
import os
import socket
import struct
import subprocess
import sys
import threading
import time
import unittest
import wave
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse
from urllib.error import HTTPError
from urllib.request import Request, urlopen

PROJ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJ))

os.environ.setdefault('LMS_HOST', '127.0.0.1')
os.environ.setdefault('LMS_PORT', '34839')          # mai contattato nei test
os.environ.setdefault('GO2RTC_BASE', 'http://127.0.0.1:9')
os.environ.setdefault('DEFAULT_VOLUME', '0.3')
os.environ.setdefault('PLAYERS', 'CAMT:testdst:02:00:00:0d:09:09:18101')

import bridge  # noqa: E402

PORTS = itertools.count(18200)


def lms_gain(x):
    """Guadagno (16.16) che Lyrion invierebbe per lo slider x (curva SqueezePlay)."""
    db = (-74 + 1.48 * x) if x <= 25 else (-37 + (37.0 / 75.0) * (x - 25))
    if db >= -30:
        return int(10 ** (db / 20) * 256 + 0.5) * 256
    return int(10 ** (db / 20) * 65536 + 0.5)


def pack_audg(new_l, new_r=None, old=0):
    # equivalente Python del pack('NNCCNN', ...) di Lyrion: N=uint32 BE, C=uint8
    new_r = new_l if new_r is None else new_r
    return struct.pack('>IIBBII', old, old, 1, 255, new_l, new_r)


def pack_strm(cmd, port=0, request=b'GET /s.wav?bytes=9600 HTTP/1.0'):
    p = bytes([ord(cmd), 0, ord('p'), 0])   # 0..3 comando/autostart/format/spare
    p += struct.pack('>I', 24000)            # 4..8 sample rate
    p += struct.pack('>I', 0)                # 8..12 replay gain
    p += b'\x00\x00' + struct.pack('>I', 0)  # 12..18 riserve
    p += struct.pack('>H', port)             # 18..20 server port
    p += socket.inet_aton('127.0.0.1')       # 20..24 server ip
    p += request + b'\x00'                   # 24.. request string
    return p


def wait_for(cond, timeout=8.0, interval=0.05):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if cond():
            return True
        time.sleep(interval)
    return cond()


class FakeSock:
    """Registra i frame slimproto inviati dal player."""

    def __init__(self):
        self.frames = []
        self.lock = threading.Lock()

    def sendall(self, data):
        with self.lock:
            self.frames.append(bytes(data))

    def events(self):
        with self.lock:
            return [f[8:12].decode('latin1') for f in self.frames if f[0:4] == b'STAT']


REAL_POPEN = subprocess.Popen  # bridge.subprocess e' il modulo globale: il patch e' globale


class FakePopen:
    """Sostituisce ffmpeg con tests/fake_ffmpeg.py; parametri dall'URL."""

    def __init__(self, cmd, **kw):
        url = cmd[cmd.index('-i') + 1]
        self._p = REAL_POPEN(
            [sys.executable, str(PROJ / 'tests' / 'fake_ffmpeg.py'), url],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        self.stdout = self._p.stdout

    def poll(self):
        return self._p.poll()

    @property
    def returncode(self):
        return self._p.returncode

    def terminate(self):
        return self._p.terminate()

    def kill(self):
        return self._p.kill()

    def wait(self, timeout=None):
        return self._p.wait(timeout)


class LiveConsumer(threading.Thread):
    """Simula il consumer go2rtc: legge il canale live WAV."""

    daemon = True

    def __init__(self, port):
        super().__init__()
        self.port = port
        self.data = b''
        self.stop_flag = False
        self.error = None

    def run(self):
        try:
            self.resp = urlopen('http://127.0.0.1:%d/live.wav' % self.port, timeout=10)
        except Exception as e:
            self.error = e
            return
        resp = self.resp
        try:
            while not self.stop_flag:
                d = resp.read(4800)
                if not d:
                    break
                if self.data == b'' and len(d) >= 44:
                    d = d[44:]   # header WAV
                self.data += d
        except Exception:
            pass
        finally:
            try:
                resp.close()
            except Exception:
                pass

    def samples(self):
        n = len(self.data) // 2
        a = array.array('h')
        a.frombytes(self.data[:n * 2])
        return a


class StalledConsumer:
    """Consumer che si collega ma non legge mai (simula un exec orfano)."""

    def __init__(self, port):
        s = socket.create_connection(('127.0.0.1', port), timeout=10)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 2048)
        s.sendall(b'GET /live.wav HTTP/1.0\r\nHost: t\r\n\r\n')
        self.sock = s

    def close(self):
        try:
            self.sock.close()
        except Exception:
            pass


class RstConsumer:
    """Consumer che chiude con RST subito dopo il GET (write dell'header fallisce)."""

    def __init__(self, port):
        s = socket.create_connection(('127.0.0.1', port), timeout=10)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
        s.sendall(b'GET /live.wav HTTP/1.0\r\nHost: t\r\n\r\n')
        s.close()


class FakeGo2rtc:
    """Finto go2rtc: /api/streams con i producer, POST /api/ffmpeg che attacca
    il consumer al canale live (come fa go2rtc con l'exec ffmpeg)."""

    def __init__(self, stream_name, live_port):
        self.stream = stream_name
        self.live_port = live_port
        self.announcement = False
        self.live_reported = True    # False = go2rtc non elenca il nostro producer (connessione zombie)
        self.talkback_ok = None      # None = si aggancia a ogni POST; False = mai
        self.talkback_stale = False  # sender agganciato a una traccia morta
        self.posts = []
        self.consumer = None
        self.stall_next = False
        self.rst_next = False
        self.stalled = None
        outer = self

        class H(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path.startswith('/api/streams'):
                    # formato reale go2rtc 1.9.x: il sender verso la camera sta nella
                    # connessione RTSP della sorgente (producer con user-agent go2rtc)
                    cam = {'url': 'rtsp://cam.example', 'user_agent': 'go2rtc/1.9.14',
                           'receivers': [{'id': 1}], 'senders': []}
                    if outer.talkback_ok:
                        cam['senders'].append({'id': 8, 'parent': 7, 'bytes': 100})
                    elif outer.talkback_stale:
                        cam['senders'].append({'id': 8, 'parent': 99, 'bytes': 5})
                    producers = [cam, {'url': 'internal'}]
                    if outer.consumer is not None and outer.live_reported:
                        producers.append({'url': 'http://127.0.0.1:%d/live.wav' % outer.live_port,
                                          'receivers': [{'id': 7}]})
                    if outer.announcement:
                        producers.append(
                            {'url': 'https://example/annuncio.wav'})
                    consumers = []
                    body = json.dumps(
                        {'streams': {outer.stream: {'producers': producers, 'consumers': consumers}}}).encode()
                    self.send_response(200)
                    self.send_header('Content-Type', 'application/json')
                    self.send_header('Content-Length', str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    self.send_response(404)
                    self.end_headers()

            def do_POST(self):
                if self.path.startswith('/api/ffmpeg'):
                    outer.posts.append(time.time())
                    q = parse_qs(urlparse(self.path).query)
                    file = (q.get('file') or [''])[0]
                    if outer.rst_next:
                        outer.rst_next = False
                        RstConsumer(outer.live_port)
                    elif outer.stall_next:
                        outer.stall_next = False
                        outer.stalled = StalledConsumer(outer.live_port)
                    elif 'live.wav' in file:
                        if outer.talkback_ok is None:
                            outer.talkback_ok = True
                        outer.consumer = LiveConsumer(outer.live_port)
                        outer.consumer.start()
                    self.send_response(200)
                    self.end_headers()
                else:
                    self.send_response(404)
                    self.end_headers()

            def log_message(self, *a):
                pass

        self.srv = HTTPServer(('127.0.0.1', 0), H)
        self.port = self.srv.server_address[1]
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def url(self):
        return 'http://127.0.0.1:%d' % self.port

    def drop_consumer(self):
        c, self.consumer = self.consumer, None
        if c:
            c.stop_flag = True
            try:
                c.resp.close()
            except Exception:
                pass

    def post_after(self, t0):
        for t in self.posts:
            if t >= t0:
                return t
        return None


class BridgeCase(unittest.TestCase):
    def setUp(self):
        self.port = next(PORTS)
        self.player = bridge.CamPlayer('CAMT', 'testdst', '02:00:00:0d:09:09', self.port)
        self.player.sock = FakeSock()
        self._old_popen = bridge.subprocess.Popen
        bridge.subprocess.Popen = FakePopen
        self._old_ip = bridge.MY_IP
        bridge.MY_IP = '127.0.0.1'
        self.player.start_live()
        self.assertTrue(wait_for(lambda: self.player._live_conns or True))
        time.sleep(0.3)

    def attach_consumer(self):
        """Collega il finto consumer go2rtc: senza di lui il loop non legge."""
        c = LiveConsumer(self.port)
        c.start()
        time.sleep(0.15)
        return c

    def tearDown(self):
        bridge.subprocess.Popen = self._old_popen
        bridge.MY_IP = self._old_ip
        self.player._post_live = lambda: None   # il keeper residuo non deve piu' avvisare (log globale)
        try:
            self.player.stop_play()
        except Exception:
            pass


class TestVolume(BridgeCase):
    def test_default_volume_before_audg(self):
        self.assertEqual(self.player.vol, 0.3)

    def test_audg_slider_values(self):
        p = self.player
        for x in (100, 50, 25, 10, 0):
            p.handle('audg', pack_audg(lms_gain(x)))
            self.assertAlmostEqual(p.vol, min(1.0, lms_gain(x) / 65536.0), places=4)
        p.handle('audg', pack_audg(65536))
        self.assertEqual(p.vol, 1.0)
        p.handle('audg', pack_audg(0))
        self.assertEqual(p.vol, 0.0)

    def test_apply_volume_q15(self):
        src = array.array('h', [32767, -32768, 1000, -1000, 1, -1])
        data = src.tobytes()
        out = array.array('h'); out.frombytes(bridge.apply_volume(data, 1.0))
        self.assertEqual(list(out), list(src))
        out = array.array('h'); out.frombytes(bridge.apply_volume(data, 0.5))
        for a, b in zip(src, out):
            self.assertAlmostEqual(abs(a) * 0.5, abs(b), delta=2)
        out = array.array('h'); out.frombytes(bridge.apply_volume(data, 0.0))
        self.assertEqual(list(out), [0] * len(src))
        # volumi molto bassi NON collassano a zero (era il difetto del Q8)
        out = array.array('h'); out.frombytes(bridge.apply_volume(src.tobytes()[:2], 0.0026))
        self.assertGreater(abs(out[0]), 0)

    def test_volume_on_live_channel(self):
        p = self.player
        cons = LiveConsumer(self.port)
        cons.start()
        # volume da slider 50 PRIMA del play: tutta la musica e' a quel gain
        p.handle('audg', pack_audg(lms_gain(50)))
        expected = min(1.0, lms_gain(50) / 65536.0)
        p.handle('strm', pack_strm('s', request=b'GET /s.wav?bytes=48000&delay=0.05 HTTP/1.0'))
        self.assertTrue(wait_for(lambda: 'STMs' in p.sock.events()), 'STMs non arrivato')
        self.assertTrue(wait_for(lambda: len(cons.data) >= 19200), 'canale live muto')
        time.sleep(0.6)
        amp = max((abs(s) for s in cons.samples()), default=0)
        self.assertGreater(amp, 200, 'nessun audio sul canale live')
        self.assertLess(abs(amp - 32767 * expected) / 32767, 0.02,
                        'ampiezza %d attesa ~%.0f' % (amp, 32767 * expected))
        # mute
        before = len(cons.data)
        p.handle('audg', pack_audg(0))
        time.sleep(0.8)
        tail = cons.data[before:][-4800:]  # solo l'ultima porzione: niente dati in volo
        tailn = len(tail) // 2
        a = array.array('h'); a.frombytes(tail[:tailn * 2])
        self.assertEqual(max((abs(s) for s in a), default=0), 0, 'mute non applicato')


class TestEndOfTrack(BridgeCase):
    def test_end_of_track_sends_one_stmd_and_stops_ticker(self):
        p = self.player
        self.attach_consumer()
        p.handle('strm', pack_strm('s', request=b'GET /s.wav?bytes=9600 HTTP/1.0'))
        self.assertTrue(wait_for(lambda: 'STMs' in p.sock.events()), 'STMs non arrivato')
        self.assertTrue(wait_for(lambda: p.sock.events().count('STMd') == 1), 'STMd non arrivato')
        self.assertFalse(p.playing)
        ev = p.sock.events()
        self.assertEqual(ev.count('STMd'), 1)
        self.assertEqual(ev.count('STMn'), 0)
        time.sleep(1.4)  # nessun nuovo STAT (ticker fermo)
        self.assertEqual(len(p.sock.events()), len(ev),
                         'STAT extra dopo la fine: %s' % p.sock.events()[len(ev):])

    def test_failed_source_sends_stmn(self):
        p = self.player
        self.attach_consumer()
        p.handle('strm', pack_strm('s', request=b'GET /s.wav?bytes=0&rc=1 HTTP/1.0'))
        self.assertTrue(wait_for(lambda: 'STMn' in p.sock.events()), 'STMn non arrivato')
        ev = p.sock.events()
        self.assertEqual(ev.count('STMd'), 0)
        self.assertEqual(ev.count('STMn'), 1)
        self.assertFalse(p.playing)

    def test_server_stop_sends_stmf_no_stmd(self):
        p = self.player
        self.attach_consumer()
        p.handle('strm', pack_strm('s', request=b'GET /s.wav?bytes=480000&delay=0.05 HTTP/1.0'))
        self.assertTrue(wait_for(lambda: 'STMs' in p.sock.events()), 'STMs non arrivato')
        time.sleep(0.5)
        p.handle('strm', pack_strm('q'))
        self.assertTrue(wait_for(lambda: 'STMf' in p.sock.events()), 'STMf non arrivato')
        time.sleep(1.5)
        ev = p.sock.events()
        self.assertEqual(ev.count('STMd'), 0)
        self.assertEqual(ev.count('STMn'), 0)
        self.assertFalse(p.playing)

    def test_two_songs_playlist(self):
        p = self.player
        self.attach_consumer()
        p.handle('strm', pack_strm('s', request=b'GET /a.wav?bytes=4800 HTTP/1.0'))
        self.assertTrue(wait_for(lambda: p.sock.events().count('STMd') == 1))
        p.handle('strm', pack_strm('s', request=b'GET /b.wav?bytes=4800 HTTP/1.0'))
        self.assertTrue(wait_for(lambda: p.sock.events().count('STMs') >= 2), 'seconda traccia non partita')
        self.assertTrue(wait_for(lambda: p.sock.events().count('STMd') == 2))
        self.assertFalse(p.playing)


class TestPause(BridgeCase):
    def test_pause_resume(self):
        p = self.player
        cons = LiveConsumer(self.port)
        cons.start()
        p.handle('strm', pack_strm('s', request=b'GET /s.wav?bytes=480000&delay=0.4 HTTP/1.0'))
        self.assertTrue(wait_for(lambda: 'STMs' in p.sock.events()), 'STMs non arrivato')
        time.sleep(0.5)
        p.handle('strm', pack_strm('p'))
        self.assertTrue(wait_for(lambda: 'STMp' in p.sock.events()), 'STMp non arrivato')
        before = len(cons.data)
        time.sleep(0.8)
        a = array.array('h')
        seg = cons.data[before:]
        a.frombytes(seg[:len(seg) // 2 * 2])
        self.assertEqual(max((abs(s) for s in a), default=0), 0, 'pausa non silenziosa')
        p.handle('strm', pack_strm('u'))
        self.assertTrue(wait_for(lambda: 'STMr' in p.sock.events()), 'STMr non arrivato')
        self.assertTrue(p.playing)
        # dopo la ripresa l'audio torna (attesa esplicita di nuovi byte non-zero)
        self.assertTrue(wait_for(lambda: len(cons.data) > before), 'audio non ripreso')


class TestPacing(BridgeCase):
    def test_overproducing_source_is_paced_not_discarded(self):
        # sorgente piu' veloce del tempo reale: il canale detta il passo,
        # nessun byte scartato, ritmo ~48000 B/s
        p = self.player
        p.handle('audg', pack_audg(65536))   # vol 1.0: i byte passano invariati
        cons = self.attach_consumer()
        # nome univoco: il log e' globale e i keeper dei player dei test precedenti
        # avvisano ogni 5 s (posting verso go2rtc assente); contano solo le righe
        # di QUESTO player, altrimenti il test dipende dai tempi di esecuzione
        p.name = 'PACING'
        with self.assertLogs('reolink-bridge', level='INFO') as lg:
            p.handle('strm', pack_strm('s',
                     request=b'GET /fast.wav?bytes=480000&pattern=ramp&delay=0.001 HTTP/1.0'))
            self.assertTrue(wait_for(lambda: 'STMs' in p.sock.events()))
            time.sleep(4.0)
        own = [l for l in lg.output if ':PACING: ' in l]
        self.assertTrue(own, 'nessuna riga di log del player sottoposto a test')
        self.assertFalse([l for l in own if 'scarto' in l or 'WARNING' in l], own)
        data = cons.data
        a = array.array('h'); a.frombytes(data[:len(data) // 2 * 2])
        # salta il silenzio iniziale (avvio di ffmpeg, atteso)
        s0 = 0
        while s0 < len(a) and a[s0] == 0:
            s0 += 1
        self.assertLess(s0, len(a), 'canale sempre muto')
        # da li' in poi la rampa deve essere consecutiva: nessun salto
        n = min(len(a) - s0, 32000)
        bad = [j for j in range(n) if a[s0 + j] != j + 1]
        self.assertEqual(bad[:5], [], 'dati saltati: %s; s0=%d; tot %d B' % (bad[:8], s0, len(data)))
        self.assertGreater(len(data), 150000, 'canale troppo lento: %d B' % len(data))
        self.assertLess(len(data), 240000, 'canale piu veloce del reale: %d B' % len(data))
        p.handle('strm', pack_strm('q'))

    def test_elapsed_freezes_during_pause(self):
        p = self.player
        self.attach_consumer()
        p.handle('strm', pack_strm('s',
                 request=b'GET /s.wav?bytes=480000&delay=0.05 HTTP/1.0'))
        self.assertTrue(wait_for(lambda: 'STMs' in p.sock.events()))
        time.sleep(0.6)
        p.handle('strm', pack_strm('p'))
        e1 = p.elapsed_ms()
        time.sleep(1.2)
        e2 = p.elapsed_ms()
        self.assertLess(abs(e2 - e1), 300, 'elapsed avanza in pausa: %d -> %d' % (e1, e2))
        p.handle('strm', pack_strm('u'))
        time.sleep(0.5)
        self.assertGreater(p.elapsed_ms(), e1 + 200)


class TestKeeper(unittest.TestCase):
    def setUp(self):
        self.port = next(PORTS)
        self.player = bridge.CamPlayer('CAMT', 'testdst', '02:00:00:0d:09:09', self.port)
        self.player.sock = FakeSock()
        self._old_popen = bridge.subprocess.Popen
        bridge.subprocess.Popen = FakePopen
        self._old_ip = bridge.MY_IP
        bridge.MY_IP = '127.0.0.1'
        self.fake = FakeGo2rtc('testdst', self.port)
        self._old_g = bridge.GO2RTC
        bridge.GO2RTC = self.fake.url()
        self.player.start_live()
        time.sleep(0.3)

    def tearDown(self):
        bridge.GO2RTC = self._old_g
        bridge.subprocess.Popen = self._old_popen
        bridge.MY_IP = self._old_ip
        self.player._post_live = lambda: None   # il keeper residuo non deve piu' avvisare (log globale)
        try:
            self.player.stop_play()
        except Exception:
            pass

    def test_announcement_detection(self):
        p = self.player
        self.assertFalse(p.announcement_active())
        self.fake.announcement = True
        self.assertTrue(p.announcement_active())
        self.fake.announcement = False
        self.assertFalse(p.announcement_active())

    def _real_consumer_attached(self):
        c = self.fake.consumer
        return c is not None and len(c.data) > 4800

    def drop_consumer_detached(self):
        """Chiude il consumer e aspetta che la SUA connessione lasci il canale.
        Aspettare '_live_conns' vuoto e' ambiguo: il keeper puo' averne gia'
        aperta un'altra e il test diventava una corsa a tempo."""
        c, self.fake.consumer = self.fake.consumer, None
        before = set(self.player._live_conns)
        if c:
            c.stop_flag = True
            try:
                c.resp.close()
            except Exception:
                pass
        self.assertTrue(wait_for(lambda: not (set(self.player._live_conns) & before), timeout=5),
                        'la vecchia connessione e\' ancora aperta')

    def test_stalled_consumer_is_dropped_and_relinked(self):
        bridge.CONN_STALL_TIMEOUT = 3.0
        try:
            p = self.player
            self.assertTrue(wait_for(lambda: p._live_conns, timeout=10))
            self.fake.stall_next = True   # prima: il prossimo POST deve dare il consumer bloccato
            self.drop_consumer_detached()
            # consumer collegato ma che non legge: dopo il timeout di stallo il
            # canale si chiude e il keeper ricollega un consumer vero
            self.assertTrue(wait_for(self._real_consumer_attached, timeout=25),
                            'canale non ricollegato dopo consumer bloccato')
            if self.fake.stalled:
                self.fake.stalled.close()
        finally:
            bridge.CONN_STALL_TIMEOUT = 30.0

    def test_rst_consumer_is_discarded_and_relinked(self):
        p = self.player
        self.assertTrue(wait_for(lambda: p._live_conns, timeout=10))
        self.fake.rst_next = True      # prima: il prossimo POST deve dare il consumer RST
        self.drop_consumer_detached()
        # il consumer muore con RST proprio sulla write dell'header: la
        # connessione va scartata (finally) e il keeper ricollega
        # il keeper riprova ogni 5 s e qui servono due tentativi (RST, poi buono)
        self.assertTrue(wait_for(self._real_consumer_attached, timeout=25),
                        'canale non ricollegato dopo RST sull\'header')

    def test_recovery_after_consumer_drop(self):
        p = self.player
        self.assertTrue(wait_for(lambda: p._live_conns, timeout=10), 'consumer non collegato')
        t0 = time.time()
        self.drop_consumer_detached()
        self.assertTrue(wait_for(lambda: self.fake.post_after(t0) is not None, timeout=12),
                        'nessuna re-iniezione')
        dt = self.fake.post_after(t0) - t0
        self.assertLess(dt, 9.0, 're-iniezione troppo lenta: %.1f s' % dt)
        self.assertTrue(wait_for(lambda: p._live_conns, timeout=12), 'consumer non ricollegato')

    def test_keeper_waits_for_announcement(self):
        p = self.player
        self.assertTrue(wait_for(lambda: p._live_conns, timeout=10))
        self.fake.announcement = True   # prima: il keeper non deve re-iniettare
        self.drop_consumer_detached()
        t0 = time.time()
        time.sleep(7)   # piu' di KEEPER_RETRY+KEEPER_POLL: non deve postare
        self.assertIsNone(self.fake.post_after(t0), 'il keeper ha interrotto un annuncio!')
        self.assertFalse(p._live_conns)
        self.fake.announcement = False
        self.assertTrue(wait_for(lambda: self.fake.post_after(t0) is not None, timeout=12),
                        're-iniezione mancante dopo la fine annuncio')
        self.assertTrue(wait_for(lambda: p._live_conns, timeout=12), 'consumer non ricollegato')

    def test_keeper_reopens_when_no_sender_to_camera(self):
        """Nessun sender verso la camera (canale di ritorno mai agganciato):
        dopo TALKBACK_PATIENCE controlli il keeper riapre il canale."""
        bridge.TALKBACK_CHECK, bridge.KEEPER_POLL, bridge.TALKBACK_PATIENCE = 0.3, 0.2, 3
        try:
            p = self.player
            self.fake.talkback_ok = False
            self.assertTrue(wait_for(lambda: p._live_conns, timeout=10))
            n0 = len(self.fake.posts)
            self.assertTrue(wait_for(lambda: len(self.fake.posts) > n0, timeout=8),
                            'nessuna riapertura')
            self.assertTrue(wait_for(lambda: p._live_conns, timeout=10), 'canale non riagganciato')
        finally:
            bridge.TALKBACK_CHECK, bridge.KEEPER_POLL, bridge.TALKBACK_PATIENCE = 5.0, 2.0, 12
            self.fake.talkback_ok = None

    def test_keeper_is_patient_while_talkback_attaches(self):
        """Dopo un riavvio di go2rtc il talkback si aggancia in 15-20 s: finche'
        manca un sender il keeper non deve riaprire (la v2.4 lo faceva a 15 s
        e staccava il talkback appena agganciato)."""
        bridge.TALKBACK_CHECK, bridge.KEEPER_POLL, bridge.TALKBACK_PATIENCE = 0.3, 0.2, 30
        try:
            p = self.player
            self.fake.talkback_ok = False
            self.assertTrue(wait_for(lambda: p._live_conns, timeout=10))
            n0 = len(self.fake.posts)
            time.sleep(2.5)          # 8 controlli senza sender: meno della pazienza
            self.assertEqual(len(self.fake.posts), n0, 'riapertura troppo fretolosa')
            self.assertTrue(p._live_conns)
        finally:
            bridge.TALKBACK_CHECK, bridge.KEEPER_POLL, bridge.TALKBACK_PATIENCE = 5.0, 2.0, 12
            self.fake.talkback_ok = None

    def test_keeper_does_not_reopen_on_stale_binding(self):
        """Sender agganciato a una traccia ferma: riaprire non serve (la camera
        rifiuta un nuovo SETUP), il keeper avvisa e lascia stare il canale."""
        bridge.TALKBACK_CHECK, bridge.KEEPER_POLL, bridge.TALKBACK_PATIENCE = 0.3, 0.2, 3
        try:
            p = self.player
            self.fake.talkback_stale = True
            with self.assertLogs('reolink-bridge', level='WARNING') as lg:
                self.assertTrue(wait_for(lambda: p._live_conns, timeout=10))
                n0 = len(self.fake.posts)
                time.sleep(3)
            self.assertEqual(len(self.fake.posts), n0, 'riapertura su traccia morta')
            self.assertTrue(p._live_conns, 'canale chiuso su traccia morta')
            self.assertTrue(any('traccia ferma' in l for l in lg.output), lg.output)
        finally:
            bridge.TALKBACK_CHECK, bridge.KEEPER_POLL, bridge.TALKBACK_PATIENCE = 5.0, 2.0, 12
            self.fake.talkback_stale = False

class TestRobustness(BridgeCase):
    def test_odd_chunk_keeps_alignment(self):
        p = self.player
        self.assertEqual(p.take_even(b'abc'), b'ab')
        self.assertEqual(p._pcm_tail, b'c')
        self.assertEqual(p.take_even(b'def'), b'cdef')
        self.assertEqual(p._pcm_tail, b'')

    def test_keeper_survives_unreachable_go2rtc(self):
        errs = []
        old_hook = threading.excepthook
        threading.excepthook = lambda a: errs.append(a)
        try:
            with self.assertLogs('reolink-bridge', level='WARNING') as lg:
                t = threading.Thread(target=self.player._post_live, daemon=True)
                t.start()
                t.join(5)
        finally:
            threading.excepthook = old_hook
        self.assertEqual(errs, [], 'eccezione non gestita in un thread: %s' % errs)
        self.assertTrue(any('keeper' in line for line in lg.output), lg.output)



class TestGo2rtcState(unittest.TestCase):
    """Stato letto dal formato reale di go2rtc 1.9.14 (dump del 18/12/2026)."""

    def setUp(self):
        self.p = bridge.CamPlayer('CAM01', 'CAM01', '02:00:00:0d:01:01', 8101)
        cam = 'rtsp://u:p@192.168.0.20:554/Preview_01_main'
        # connessione RTSP della sorgente camera: receiver video/audio + sender
        # del canale di ritorno, agganciato al receiver 102 del producer live
        self.cam_src = {'url': cam, 'user_agent': 'go2rtc/1.9.14',
                        'receivers': [{'id': 101, 'codec': {'codec_name': 'h264'}}],
                        'senders': [{'id': 93, 'parent': 102, 'bytes': 1379520}]}
        self.live = {'url': 'http://172.30.0.22:8101/live.wav',
                     'receivers': [{'id': 102, 'codec': {'codec_name': 'pcm_mulaw'}}]}
        self.frigate = {'url': None, 'user_agent': 'FFmpeg Frigate/0.18.4',
                        'senders': [{'id': 54, 'parent': 101, 'bytes': 139087958}]}
        self.body = {'streams': {'CAM01': {'producers': [self.cam_src, {'url': 'internal'}, self.live],
                                           'consumers': [self.frigate]}}}
        self.HEALTHY = {'live': True, 'foreign': [], 'talkback': True, 'stale': False,
                        'bytes': 1379520}
        outer = self

        class H(BaseHTTPRequestHandler):
            def do_GET(self):
                b = json.dumps(outer.body).encode()
                self.send_response(200)
                self.send_header('Content-Length', str(len(b)))
                self.end_headers()
                self.wfile.write(b)

            def log_message(self, *a):
                pass

        self.srv = HTTPServer(('127.0.0.1', 0), H)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self._old_g = bridge.GO2RTC
        bridge.GO2RTC = 'http://127.0.0.1:%d' % self.srv.server_address[1]

    def tearDown(self):
        bridge.GO2RTC = self._old_g
        self.srv.shutdown()
        self.srv.server_close()

    def test_healthy(self):
        self.assertEqual(self.p.go2rtc_state(), self.HEALTHY)
        self.assertFalse(self.p.announcement_active())

    def test_stale_sender_under_the_camera_consumer(self):
        """Stato delle 17:42 del 18/12: il sender sta in un consumer rtsp con
        user-agent go2rtc ed e' agganciato a una traccia di un producer fermo."""
        self.cam_src['senders'] = []
        self.live['receivers'][0]['id'] = 157
        self.body['streams']['CAM01']['consumers'].append(
            {'url': 'rtsp://u:p@192.168.0.20:554/Preview_01_main', 'user_agent': 'go2rtc/1.9.14',
             'senders': [{'id': 191, 'parent': 151, 'bytes': 84}]})
        st = self.p.go2rtc_state()
        self.assertEqual((st['live'], st['talkback'], st['stale'], st['bytes']), (True, False, True, 84))
        self.assertFalse(self.p.announcement_active())

    def test_announcement_made_through_go2rtc(self):
        self.body['streams']['CAM01']['producers'][-1] = {
            'url': 'http://192.168.0.10:8088/annuncio.wav'}
        st = self.p.go2rtc_state()
        self.assertEqual((st['live'], st['talkback']), (False, False))
        self.assertEqual(len(st['foreign']), 1)
        self.assertTrue(self.p.announcement_active())

    def test_no_sender_to_camera(self):
        self.cam_src['senders'] = []
        st = self.p.go2rtc_state()
        self.assertEqual((st['live'], st['talkback'], st['stale']), (True, False, False))

    def test_frigate_senders_are_not_toward_the_camera(self):
        """I sender di Frigate non contano: non vanno verso la camera."""
        self.cam_src['senders'] = []
        self.cam_src['user_agent'] = ''
        st = self.p.go2rtc_state()
        self.assertEqual((st['talkback'], st['stale'], st['bytes']), (False, False, 0))

    def test_unreadable_api_is_none(self):
        bridge.GO2RTC = 'http://127.0.0.1:9'
        self.assertIsNone(self.p.go2rtc_state())
        self.assertFalse(self.p.announcement_active())


class TestAnnouncements(unittest.TestCase):
    """Annunci mixati nel canale live (v2.4, 18/12/2026)."""

    def setUp(self):
        bridge.PLAYERS_OBJ.clear()     # l'API deve vedere solo il player di questo test
        self.port = next(PORTS)
        self.player = bridge.CamPlayer('CAMT', 'testdst', '02:00:00:0d:09:09', self.port)
        self.player.sock = FakeSock()
        self._old_popen = bridge.subprocess.Popen
        bridge.subprocess.Popen = FakePopen
        self._old_ip = bridge.MY_IP
        bridge.MY_IP = '127.0.0.1'
        self._old_bind = bridge.API_BIND
        bridge.API_BIND = '127.0.0.1'
        self.player.start_live()
        time.sleep(0.3)
        self.cons = LiveConsumer(self.port)
        self.cons.start()
        time.sleep(0.15)
        self.api = None

    def tearDown(self):
        bridge.PLAYERS_OBJ.clear()
        bridge.subprocess.Popen = self._old_popen
        bridge.MY_IP = self._old_ip
        bridge.API_BIND = self._old_bind
        if self.api:
            self.api.shutdown()
            self.api.server_close()
        try:
            self.player.stop_play()
        except Exception:
            pass

    @staticmethod
    def tone(sec, amp=1000):
        """PCM 24 kHz: tono quadro a ampiezza amp."""
        return array.array('h', [amp, -amp] * int(sec * 12000)).tobytes()

    @staticmethod
    def wav(sec, amp=1000, rate=24000):
        """WAV con lo stesso tono: senza ricampionamento i valori restano esatti."""
        b = io.BytesIO()
        with wave.open(b, 'wb') as w:
            w.setnchannels(1)
            w.setsampwidth(2)
            w.setframerate(rate)
            w.writeframes(TestAnnouncements.tone(sec, amp))
        return b.getvalue()

    def mark(self):
        """Offset pari nel flusso ricevuto dal consumer (allineato ai campioni)."""
        return len(self.cons.data) - len(self.cons.data) % 2

    def segment(self, since):
        seg = self.cons.data[since:]
        a = array.array('h')
        a.frombytes(seg[:len(seg) // 2 * 2])
        return a

    def start_api(self):
        self.api = bridge.start_api(port=0)
        return 'http://127.0.0.1:%d' % self.api.server_address[1]

    def post(self, base, qs='', data=None, headers=None):
        req = Request(base + '/announce' + qs, data=data, method='POST',
                      headers=headers or {})
        try:
            with urlopen(req, timeout=20) as r:
                return r.status, json.loads(r.read().decode())
        except HTTPError as e:
            return e.code, json.loads(e.read().decode())

    def test_announcement_on_idle_channel_then_silence(self):
        p = self.player
        since = self.mark()
        self.assertTrue(p.enqueue_announce(self.tone(0.1), 'test'))
        self.assertTrue(wait_for(lambda: len(self.cons.data) > since + 9600 * 4))
        self.assertEqual(set(abs(s) for s in self.segment(since)), {0, 1000})
        self.assertEqual(sum(1 for s in self.segment(since) if abs(s) == 1000), 2400)
        time.sleep(0.8)
        self.assertEqual(set(self.segment(since)[-4800:]), {0}, 'canale non tornato silenzioso')
        self.assertFalse(p.ann_active())

    def test_announcement_overrides_music_and_resumes(self):
        p = self.player
        p.handle('strm', pack_strm('s', request=b'GET /s.wav?bytes=480000&delay=0.05 HTTP/1.0'))
        self.assertTrue(wait_for(lambda: 'STMs' in p.sock.events()), 'STMs non arrivato')
        self.assertTrue(wait_for(lambda: max(self.segment(0)[-4800:]) > 9000), 'musica non partita')
        since = self.mark()
        self.assertTrue(p.enqueue_announce(self.tone(0.6), 'test'))     # 3 chunk esatti
        e1, w1 = p.elapsed_ms(), time.time()
        self.assertTrue(wait_for(lambda: len(self.cons.data) > since + 9600 * 8, timeout=8))
        amp = [abs(s) for s in self.segment(since)]
        self.assertIn(1000, amp, 'annuncio non riprodotto')
        i = amp.index(1000)
        self.assertEqual(set(amp[i:i + 14400]), {1000}, 'annuncio non continuo')
        self.assertGreater(max(amp[i + 14400:i + 24000], default=0), 9000,
                           'musica non ripresa dopo l\'annuncio')
        e2, w2 = p.elapsed_ms(), time.time()
        self.assertLessEqual(e2 - e1, (w2 - w1) * 1000 - 500,
                             'elapsed non tiene conto del tempo dell\'annuncio')
        self.assertTrue(p.playing and not p.paused)

    def test_queue_full_and_expired(self):
        """Coda piena, scadenza e tempo conteggiato: su un player senza canale
        (nessun thread), cosi' l'annuncio non viene preso subito dal canale live."""
        p = bridge.CamPlayer('CAMQ', 'testdstq', '02:00:00:0d:09:10', next(PORTS))
        qmax, ttl = bridge.ANNOUNCE_QUEUE_MAX, bridge.ANNOUNCE_TTL
        try:
            bridge.ANNOUNCE_QUEUE_MAX = 1
            self.assertTrue(p.enqueue_announce(self.tone(0.1), 'a'))
            self.assertFalse(p.enqueue_announce(self.tone(0.1), 'b'), 'coda piena accettata')
            chunk, vol = p.ann_take(9600)          # 0.1 s di tono + 0.1 s di silenzio
            self.assertEqual((len(chunk), vol), (9600, bridge.ANNOUNCE_VOLUME))
            self.assertEqual(sum(1 for i in range(0, 9600, 2)
                                 if chunk[i] or chunk[i + 1]), 2400)
            self.assertFalse(p.ann_active())
            self.assertAlmostEqual(p._paused_total, 0.2, places=3,
                                   msg="tempo dell'ultimo chunk non contato")
            bridge.ANNOUNCE_TTL = 0.2
            self.assertTrue(p.enqueue_announce(self.tone(0.1), 'scaduto'))
            time.sleep(0.4)
            self.assertIsNone(p.ann_take(9600), 'annuncio scaduto non scartato')
            self.assertFalse(p.ann_active())
            self.assertAlmostEqual(p._paused_total, 0.2, places=3)
        finally:
            bridge.ANNOUNCE_QUEUE_MAX, bridge.ANNOUNCE_TTL = qmax, ttl

    def test_api_body_status_and_volume(self):
        p = self.player
        base = self.start_api()
        bridge.subprocess.Popen = REAL_POPEN      # serve il vero ffmpeg per la decodifica
        try:
            since = self.mark()
            code, out = self.post(base, '?cams=camt&volume=0.5', data=self.wav(0.1),
                                  headers={'Content-Type': 'audio/wav'})
            self.assertEqual(code, 200, out)
            self.assertTrue(out['ok'], out)
            self.assertEqual(out['results']['CAMT']['queued'], True, out)
            self.assertEqual(out['results']['CAMT']['live'], True, out)
            self.assertAlmostEqual(out['duration'], 0.1, places=2)
            self.assertTrue(wait_for(lambda: len(self.cons.data) > since + 9600 * 4))
            self.assertEqual(set(abs(s) for s in self.segment(since)), {0, 500}, 'volume annunci')
            self.assertEqual(sum(1 for s in self.segment(since) if abs(s) == 500), 2400)
            with urlopen(base + '/status', timeout=10) as r:
                st = json.loads(r.read().decode())
            self.assertEqual(st['version'], bridge.VERSION)
            self.assertEqual(st['players']['CAMT']['announce_active'], False)
            self.assertEqual(st['players']['CAMT']['announce_queued'], 0)
        finally:
            bridge.subprocess.Popen = FakePopen

    def test_api_url_download(self):
        base = self.start_api()
        data = self.wav(0.1)

        class H(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header('Content-Length', str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *a):
                pass

        srv = HTTPServer(('127.0.0.1', 0), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        bridge.subprocess.Popen = REAL_POPEN
        try:
            since = self.mark()
            code, out = self.post(base, '?cams=CAMT&url=http://127.0.0.1:%d/annuncio-123.wav'
                                  % srv.server_address[1])
            self.assertEqual(code, 200, out)
            self.assertTrue(wait_for(lambda: len(self.cons.data) > since + 9600 * 4))
            self.assertEqual(set(abs(s) for s in self.segment(since)), {0, 1000})
        finally:
            srv.shutdown()
            srv.server_close()
            bridge.subprocess.Popen = FakePopen

    def test_api_errors(self):
        base = self.start_api()
        bridge.subprocess.Popen = REAL_POPEN
        try:
            self.assertEqual(self.post(base)[0], 400)                      # nessuna camera
            self.assertEqual(self.post(base, '?cams=NOPE', data=self.wav(0.05))[0], 404)
            self.assertEqual(self.post(base, '?cams=CAMT')[0], 400)        # nessun audio
            self.assertEqual(self.post(base, '?cams=CAMT&url=ftp://x/a.wav')[0], 400)
            self.assertEqual(self.post(base, '?cams=CAMT&url=http://127.0.0.1:9/a.wav')[0], 502)
            self.assertEqual(self.post(base, '?cams=CAMT', data=b'non e\' audio')[0], 422)
            self.assertEqual(self.post(base, '?cams=CAMT&volume=7', data=self.wav(0.05))[0], 400)
        finally:
            bridge.subprocess.Popen = FakePopen


if __name__ == '__main__':
    unittest.main()
