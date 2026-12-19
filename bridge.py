#!/usr/bin/env python3
"""
LMS/Lyrion - Reolink camera audio bridge  (v2.0)
================================================
Virtual Squeezebox players for Reolink cameras via go2rtc talkback.

v2 design:
  - ONE persistent WAV channel per camera (silence when idle, music when playing)
  - volume applied IN-PROCESS on PCM samples (instant, no stream restarts,
    Lyrion pause fades work smoothly)
  - single live session per camera, with keeper + duplicate detection
  - correct SlimProto state machine (STMc/STMh/STMa/STMs/STMt/STMp/STMr/STMf)

v2.5 (18/12/2026 sera): keeper che non rompe il talkback.
  La sanita' del canale si misura dal sender verso la camera (canale di ritorno
  RTSP della sorgente camera): deve essere agganciato a un receiver del producer
  live. Con go2rtc 1.9.14 e le Reolink la camera accetta il SETUP del canale di
  ritorno una volta per sessione: una riapertura del canale live quando il
  sender e' gia' agganciato lo stacca ("wrong response on SETUP") e l'audio
  resta muto. Quindi: traccia morta -> solo avviso; nessun sender -> una
  riapertura sola, dopo TALKBACK_PATIENCE controlli e non piu' spesso di
  TALKBACK_REOPEN_EVERY (dopo un riavvio di go2rtc il talkback si aggancia in
  15-20 s: la v2.4 riapriva a 15 s e lo staccava).
  Dopo un riavvio del BRIDGE l'audio resta muto finche' non si riavvia
  go2rtc (Frigate): e' il comportamento noto del 25/11.

v2.4 (18/12/2026): annunci DENTRO il bridge + keeper onesto.
  - POST /announce (porta API_PORT): l'annuncio viene decodificato (ffmpeg) e
    mixato nel canale live gia' aperto; il producer su go2rtc non cambia mai
    (prima: ogni annuncio via API go2rtc faceva due cambi di producer e il
    talkback verso la camera crollava/ripartiva in ritardo o per niente).
  - GET /status: stato dei player e cosa vede davvero go2rtc (diagnostica).
  - keeper: non si fida piu' della sola connessione aperta. Legge /api/streams
    (campo 'url' di go2rtc 1.9.x: 'source' non esiste, il vecchio controllo era
    sempre falso) e riapre il canale se il nostro producer non c'e' piu' o se
    manca il talkback verso la camera (connessioni zombie dopo un recreate di
    Frigate). Il riconoscimento degli annunci fatti via go2rtc usa lo stesso
    formato reale.

v2.3 (25/11/2026): canale live robusto ai consumer bloccati (zombie): timeout
  di stallo 30 s su ogni connessione, pulizia garantita in finally (anche se
  la scrittura dell'header fallisce), iniezioni scaglionate all'avvio
  (2 s tra le camere: evita SETUP simultanei alle camere) e avviso dopo 5
  tentativi falliti (con cadenza piu' lenta).

v2.2 (25/11/2026): keeper announcement-aware - controlla via API se un altro
  ffmpeg (annuncio TTS) sta usando lo stream go2rtc: in quel caso attende;
  altrimenti re-inietta il canale entro 5 s (prima: fino a 40 s di musica
  fermi dopo un annuncio). Retry/poll 5 s / 2 s.

v2.1 fixes (25/11/2026):
  - audg: Lyrion sends gains as 16.16 fixed point (65536 = 0 dB), NOT 0-100:
    the old parse collapsed any value to 1.00 and ignored 0 (volume always
    full, mute broken). Now vol = newL/65536, always applied; Q15 gain.
  - end of track: when the source ends, send STAT 'STMd' (decoder has no more
    data) so Lyrion advances to the next song or stops; on source failure send
    'STMn'. v2.0 never sent them: the player stayed in "play" forever at the
    end of the track and a playlist never went past the first song.
  - keeper: POST to go2rtc wrapped in try/except (no traceback while the stack
    is restarting)
  - PCM chunks with odd length no longer corrupt the s16le sample alignment

Environment:
  LMS_HOST, LMS_PORT (3483), GO2RTC_BASE, DEFAULT_VOLUME, LOG_LEVEL,
  PLAYERS = "NAME:GO2RTC_STREAM:MAC:HTTP_PORT,..."
"""
import collections, json, os, socket, struct, subprocess, threading, time, urllib.request, logging
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse
import array

logging.basicConfig(level=os.environ.get('LOG_LEVEL', 'INFO'),
                    format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger('reolink-bridge')

LMS_HOST = os.environ.get('LMS_HOST', 'localhost')
LMS_PORT = int(os.environ.get('LMS_PORT', '3483'))
GO2RTC = os.environ.get('GO2RTC_BASE', 'http://localhost:1984')
DEFAULT_VOLUME = float(os.environ.get('DEFAULT_VOLUME', '0.4'))

PLAYERS = []
for entry in os.environ.get('PLAYERS', '').split(','):
    parts = entry.strip().split(':')
    if len(parts) >= 4:
        PLAYERS.append((parts[0], parts[1], ':'.join(parts[2:-1]), int(parts[-1])))
if not PLAYERS:
    raise SystemExit('PLAYERS not configured')

CAPS = 'Model=reolink-bridge,AccuratePlayPoints=1,HasDigitalOut=1,Firmware=2.0,mp3,flc,ogg,aif,pcm'
RATE = 48000          # bytes/s of 24kHz s16le mono
CHUNK = 9600          # 200ms of audio
VERSION = '2.5'
KEEPER_POLL = 2.0     # s: quanto spesso il keeper controlla il consumer
KEEPER_RETRY = 5.0    # s: attesa tra i tentativi di (ri)iniezione del canale
CONN_STALL_TIMEOUT = 30.0   # s: consumer che non legge -> si chiude il canale
KEEPER_WARN_AFTER = 5       # tentativi prima di avvisare che il canale non attacca
TALKBACK_CHECK = float(os.environ.get('TALKBACK_CHECK', '5'))   # s tra i controlli del talkback (0 = disabilitato)
TALKBACK_PATIENCE = int(os.environ.get('TALKBACK_PATIENCE', '12'))  # controlli senza sender prima di riaprire (12 x 5 s)
TALKBACK_REOPEN_EVERY = float(os.environ.get('TALKBACK_REOPEN_EVERY', '300'))  # s: una riapertura forzata al massimo ogni tanto
GO2RTC_TIMEOUT = 5.0         # s: timeout delle GET all'API go2rtc

API_PORT = int(os.environ.get('API_PORT', '8190'))      # 0 = API annunci disabilitata
API_BIND = os.environ.get('API_BIND', '0.0.0.0')
ANNOUNCE_VOLUME = float(os.environ.get('ANNOUNCE_VOLUME', '1.0'))
ANNOUNCE_MAX_SEC = float(os.environ.get('ANNOUNCE_MAX_SEC', '120'))
ANNOUNCE_MAX_BYTES = 32 * 1024 * 1024
ANNOUNCE_QUEUE_MAX = 8       # annunci in coda per camera
ANNOUNCE_TTL = 30.0          # s: oltre, un annuncio non ancora riprodotto viene scartato

PLAYERS_OBJ = {}             # CamPlayer vivi, per l'API annunci

MY_IP = None


def pack_msg(op, payload):
    return op.encode() + struct.pack('>I', len(payload)) + payload


def apply_volume(data, vol):
    """Gain on s16le samples (software volume: instant, no restarts).

    Q15 fixed-point gain: identity at vol=1.0, fine resolution at low volumes
    (a Q8 gain collapsed anything below ~1/256 to silence).
    """
    if vol >= 0.995:
        return data
    a = array.array('h')
    a.frombytes(data)
    v = int(round(vol * 32768))
    for i in range(len(a)):
        x = (a[i] * v) >> 15
        if x > 32767:
            x = 32767
        elif x < -32768:
            x = -32768
        a[i] = x
    return a.tobytes()


class CamPlayer:
    def __init__(self, name, stream, mac, port):
        self.name, self.stream, self.port = name, stream, port
        self.macb = bytes(int(x, 16) for x in mac.split(':'))
        self.vol = DEFAULT_VOLUME
        self.paused = False
        self.playing = False
        self.proc = None
        self.sock = None
        self._current_url = None
        self._rx_bytes = 0
        self._last_rx = 0.0
        self._start_ts = 0.0
        self._first_byte = False
        self._live_conns = set()
        self._pcm_tail = b''      # odd byte of a chunk: keeps s16le alignment
        self._eof_signalled = False
        self._paused_total = 0.0    # tempo accumulato in pausa (elapsed onesto)
        self._pause_started = None
        self._ann_lock = threading.Lock()
        self._ann_q = collections.deque()   # (pcm, label, volume, enqueued_at)
        self._ann_cur = None                # [pcm, label, volume, pos]
        PLAYERS_OBJ[id(self)] = self

    # ---------------- slimproto client ----------------
    def connect(self):
        self.start_live()
        while True:
            try:
                self.sock = socket.create_connection((LMS_HOST, LMS_PORT), timeout=10)
                self.sock.settimeout(1.0)
                self.hello()
                self.loop()
            except Exception as e:
                log.info('%s: disconnected (%s); retry 5s', self.name, e)
                time.sleep(5)

    def hello(self):
        payload = struct.pack('>BB6s16sHII2s', 12, 0, self.macb, b'\x00' * 16, 0, 0, 0, b'it') + CAPS.encode()
        self.sock.sendall(pack_msg('HELO', payload))
        self.sock.sendall(pack_msg('SETD', b'\x00' + self.name.encode()))
        log.info('%s: HELO (mac %s)', self.name, ':'.join('%02x' % b for b in self.macb))

    def send_stat(self, event, ms=0):
        rx = self._rx_bytes
        payload = struct.pack('>4sBBBIIIIHIIIIHIIH',
                              event.encode(), 0, 0, 0,
                              65536, min(65535, rx), (rx >> 32) & 0xffffffff, rx & 0xffffffff,
                              0xffff, int(time.time() * 1000) & 0x7fffffff,
                              65536, min(65535, int((time.time() - self._start_ts) * 24000)) if self.playing else 0,
                              ms // 1000, 0, ms % 1000, 0, 0)
        try:
            self.sock.sendall(pack_msg('STAT', payload))
        except Exception:
            pass

    def loop(self):
        buf = b''
        while True:
            try:
                chunk = self.sock.recv(4096)
            except socket.timeout:
                continue
            if not chunk:
                raise ConnectionError('closed by server')
            buf += chunk
            while len(buf) >= 6:
                length = struct.unpack('>H', buf[:2])[0]      # includes opcode
                op = buf[2:6]
                if len(buf) < 2 + length:
                    break
                payload = buf[6:6 + max(0, length - 4)]
                buf = buf[2 + length:]
                self.handle(op.decode('latin1').lower(), payload)

    def handle(self, op, p):
        if op == 'setd' and p and p[0] == 0:
            self.sock.sendall(pack_msg('SETD', b'\x00' + self.name.encode()))
        elif op == 'audg' and len(p) >= 18:
            # Lyrion 'audg' (Squeezebox2.pm): pack('NNCCNN', oldL, oldR, dvc,
            # preamp, newL, newR) [+ trailing seq]: no MAC in the payload.
            # Gains are 16.16 fixed point: 65536 = 0 dB (unity).
            new_l = struct.unpack('>I', p[10:14])[0]
            v = min(1.0, new_l / 65536.0)
            if v != self.vol:
                log.info('%s: volume %.3f (gain %d, software immediato)',
                         self.name, v, new_l)
            self.vol = v
        elif op == 'strm':
            cmd = chr(p[0]) if p else ''
            if cmd in ('s', 'p', 'u', 'q', 'f'):
                log.info('%s: comando %r', self.name, cmd)
            if cmd == 's':
                self.send_stat('STMc')
                raw = p[24:].split(b'\x00')[0].decode('latin1', 'replace').strip()
                if raw.startswith('GET '):
                    parts = raw.split(' ')
                    path = parts[1] if len(parts) > 1 else raw[4:]
                    port = struct.unpack('>H', p[18:20])[0] or 80
                    ip = socket.inet_ntoa(p[20:24])
                    if ip in ('0.0.0.0', '127.0.0.1'):
                        ip = LMS_HOST
                    url = 'http://%s:%d%s' % (ip, port, path)
                else:
                    url = raw
                log.info('%s: PLAY %s', self.name, url)
                self.start_play(url)
                self.send_stat('STMh')
            elif cmd == 'p':
                self.paused = True
                if self._pause_started is None:
                    self._pause_started = time.time()
                self.send_stat('STMp')
            elif cmd == 'u':
                if self._pause_started is not None:
                    self._paused_total += time.time() - self._pause_started
                    self._pause_started = None
                self.paused = False
                if not (self.proc and self.proc.poll() is None) and self._current_url:
                    self.start_play(self._current_url)
                self.send_stat('STMr')
            elif cmd in ('q', 'f'):
                self.stop_play()
                self.send_stat('STMf')
            elif cmd == 't':
                self.send_stat('STMt', self.elapsed_ms())

    def elapsed_ms(self):
        if not self.playing:
            return 0
        now = time.time()
        paused = self._paused_total
        if self._pause_started is not None:
            paused += now - self._pause_started
        return int((now - self._start_ts - paused) * 1000)

    # ---------------- audio source ----------------
    def start_play(self, url):
        self.stop_play()
        self._current_url = url
        self.proc = subprocess.Popen(
            ['ffmpeg', '-loglevel', 'error', '-re', '-fflags', 'nobuffer', '-i', url,
             '-ar', '24000', '-ac', '1', '-f', 's16le', 'pipe:1'],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        self.playing = True
        self.paused = False
        self._first_byte = False
        self._eof_signalled = False
        self._pcm_tail = b''
        self._paused_total = 0.0
        self._pause_started = None
        self._start_ts = time.time()
        self._last_rx = time.time()

    def stop_play(self):
        self.playing = False
        self.paused = False
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(3)
            except Exception:
                self.proc.kill()
        self.proc = None

    def take_even(self, data):
        """Prepend the leftover byte and return only s16le-aligned bytes
        (an odd trailing byte is kept for the next chunk)."""
        data = self._pcm_tail + data
        if len(data) & 1:
            self._pcm_tail = data[-1:]
            return data[:-1]
        self._pcm_tail = b''
        return data

    def source_finished(self, returncode):
        """Source ended (not by a server command): tell Lyrion.

        STMd = 'decoder has no more data' -> Lyrion advances to the next song
        or ends the playlist; STMn = source failed -> it skips it.
        """
        if self._eof_signalled or not self.playing:
            return
        self._eof_signalled = True
        if self._first_byte and returncode == 0:
            log.info('%s: fine traccia -> STMd', self.name)
            self.send_stat('STMd')
        else:
            log.info('%s: sorgente fallita (rc=%s) -> STMn', self.name, returncode)
            self.send_stat('STMn')
        self.playing = False
        self.proc = None

    # ---------------- annunci (mixati nel canale live) ----------------
    def enqueue_announce(self, pcm, label='annuncio', volume=None):
        """Accoda un annuncio (PCM 24 kHz mono s16le). False se la coda e' piena."""
        if len(pcm) & 1:
            pcm = pcm[:-1]
        if not pcm:
            return False
        with self._ann_lock:
            if len(self._ann_q) >= ANNOUNCE_QUEUE_MAX:
                return False
            self._ann_q.append((pcm, label, ANNOUNCE_VOLUME if volume is None else volume,
                                time.time()))
            return True

    def ann_active(self):
        with self._ann_lock:
            return self._ann_cur is not None or bool(self._ann_q)

    def ann_take(self, n):
        """Prossimi n byte dell'annuncio in corso (completati con silenzio).

        Ritorna None se non c'e' nulla da riprodurre, altrimenti (dati, volume).
        Il tempo passato a riprodurre l'annuncio viene conteggiato come pausa:
        l'elapsed verso Lyrion resta onesto (la musica riprende dov'era).
        """
        with self._ann_lock:
            now = time.time()
            if self._ann_cur is None:
                cur = None
                while self._ann_q:
                    pcm, label, vol, t = self._ann_q.popleft()
                    if now - t <= ANNOUNCE_TTL:
                        cur = [pcm, label, vol, 0]
                        break
                    log.info('%s: annuncio scaduto scartato (%s)', self.name, label)
                if cur is None:
                    return None
                self._ann_cur = cur
                log.info('%s: annuncio: %s (%.1f s)', self.name, label, len(cur[0]) / RATE)
            cur = self._ann_cur
            # ogni chunk emesso e tempo in cui la musica sta ferma
            self._paused_total += n / RATE
            chunk = cur[0][cur[3]:cur[3] + n]
            cur[3] += len(chunk)
            if cur[3] >= len(cur[0]):
                self._ann_cur = None
                log.info('%s: annuncio finito (%s)', self.name, cur[1])
            return chunk + bytes(n - len(chunk)), cur[2]

    def ann_abort(self):
        """Il canale si e' chiuso a meta' annuncio: il resto e' perso (non si
        ripete da capo al ricollegamento)."""
        with self._ann_lock:
            if self._ann_cur is not None:
                log.info('%s: annuncio interrotto (%s)', self.name, self._ann_cur[1])
                self._ann_cur = None

    # ---------------- hot channel ----------------
    def start_live(self):
        threading.Thread(target=self.serve_live, daemon=True).start()
        threading.Thread(target=self.live_keeper, daemon=True).start()
        threading.Thread(target=self.status_ticker, daemon=True).start()

    def serve_live(self):
        player = self

        class H(BaseHTTPRequestHandler):
            def do_GET(self):
                hdr = struct.pack('<4sI4s4sIHHIIHH4sI',
                                  b'RIFF', 0xFFFFFFFF, b'WAVE', b'fmt ', 16, 1, 1, 24000, RATE, 2, 16,
                                  b'data', 0xFFFFFFFF)
                pending = b''
                import select
                player._live_conns.add(self.connection)
                try:
                    # consumer che smette di leggere (go2rtc morto/exec orfano):
                    # buffer di invio piccolo + timeout -> il keeper ricollega presto
                    self.connection.settimeout(CONN_STALL_TIMEOUT)
                    try:
                        self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF,
                                                   2 * CHUNK)
                    except OSError:
                        pass
                    self.send_response(200)
                    self.send_header('Content-Type', 'audio/wav')
                    self.end_headers()
                    self.wfile.write(hdr)
                    while True:
                        out = pending
                        pending = b''
                        ann = player.ann_take(CHUNK) if player.ann_active() else None
                        hold = None
                        proc = None if ann is not None else player.proc
                        # backpressure: si legge solo cio' che il canale puo'
                        # suonare (rate tempo reale). ffmpeg resta bloccato
                        # sulla pipe piena: nessuno scarto di audio.
                        if (proc is not None and proc.poll() is None
                                and not player.paused and len(out) < CHUNK):
                            r, _, _ = select.select([proc.stdout], [], [], 0.15)
                            if r:
                                data = proc.stdout.read1(
                                    min(16384, 2 * CHUNK - len(out)))
                                if data:
                                    data = player.take_even(data)
                                    if data:
                                        if not player._first_byte:
                                            player._first_byte = True
                                            log.info('%s: primo byte dopo %.1fs', player.name,
                                                     time.time() - player._start_ts)
                                            player.send_stat('STMa')
                                            player.send_stat('STMs')
                                        out += apply_volume(data, player.vol)
                                        player._rx_bytes += len(data)
                                        player._last_rx = time.time()
                        if ann is not None:
                            # annuncio: la musica gia' letta aspetta fine annuncio
                            hold = out
                            out = apply_volume(ann[0], ann[1])
                        if len(out) >= CHUNK:
                            self.wfile.write(out[:CHUNK])
                            pending = out[CHUNK:]
                            if len(pending) > 60000:
                                log.warning('%s: pending %d, scarto', player.name, len(pending))
                                pending = pending[-CHUNK:]
                        else:
                            self.wfile.write(out + b'\x00' * (CHUNK - len(out)))
                        if hold is not None:
                            pending = hold
                        self.wfile.flush()
                        # source ended (not by command): signal Lyrion once,
                        # after all pending audio has been written
                        if (ann is None and player.playing and not player.paused
                                and player.proc is not None and not pending
                                and player.proc.poll() is not None):
                            player.source_finished(player.proc.returncode)
                        time.sleep(0.2)
                except Exception:
                    pass
                finally:
                    try:
                        self.connection.close()
                    except Exception:
                        pass
                    player._live_conns.discard(self.connection)
                    player.ann_abort()

            def log_message(self, *a):
                pass

        srv = None
        while srv is None:
            try:
                srv = HTTPServer(('0.0.0.0', self.port), H)
                srv.timeout = 1
                log.info('%s: canale live su porta %d', self.name, self.port)
            except OSError as e:
                log.warning('%s: porta %d occupata (%s), retry 5s', self.name, self.port, e)
                time.sleep(5)
        while True:
            try:
                srv.handle_request()
            except Exception:
                time.sleep(0.2)

    def go2rtc_state(self):
        """Stato del NOSTRO stream go2rtc letto da GET /api/streams (go2rtc 1.9.x).

          live     = il producer e' il nostro canale (http://<ip>:<porta>/live.wav)
          foreign  = altri producer http(s) (annuncio via API go2rtc, ecc.); le
                     sorgenti dello stream (rtsp:, isapi:, ...) non contano
          talkback = l'audio del canale live arriva alla camera: esiste un sender
                     verso la camera agganciato a un receiver del producer live.
                     Il sender sta nella connessione RTSP della sorgente camera
                     (user-agent go2rtc), elencata tra i producer o tra i consumer
          stale    = c'e' un sender verso la camera ma agganciato a un'altra
                     traccia (producer live precedente, fermo): silenzio, e una
                     riapertura non lo ripara (la camera rifiuta un nuovo SETUP
                     del canale di ritorno)
          bytes    = byte spediti verso la camera (RTP continuo anche nel silenzio)
        None se l'API non e' leggibile: nessuna decisione sui dati mancanti.
        """
        try:
            with urllib.request.urlopen(GO2RTC + '/api/streams',
                                        timeout=GO2RTC_TIMEOUT) as r:
                data = json.loads(r.read().decode('utf-8', 'replace'))
        except Exception:
            return None
        st = data.get('streams', data).get(self.stream) if isinstance(data, dict) else None
        if not isinstance(st, dict):
            return None
        mine = ':%d/live.wav' % self.port
        live, foreign = False, []
        live_receivers, senders = set(), []
        objs = [o for o in (st.get('producers') or []) + (st.get('consumers') or [])
                if isinstance(o, dict)]
        for o in objs:
            url = o.get('url')
            url = url if isinstance(url, str) else ''
            if mine in url:
                live = True
                live_receivers.update(r.get('id') for r in o.get('receivers') or []
                                      if isinstance(r, dict))
            elif (url and url != 'internal'
                  and ('://' not in url or url.lower().startswith(('http://', 'https://')))):
                foreign.append(url)
            if url.startswith('rtsp://') and str(o.get('user_agent') or '').lower().startswith('go2rtc'):
                senders.extend(x for x in o.get('senders') or [] if isinstance(x, dict))
        talkback = any(x.get('parent') in live_receivers for x in senders)
        return {
            'live': live,
            'foreign': foreign,
            'talkback': talkback,
            'stale': bool(senders) and not talkback,
            'bytes': sum(int(x.get('bytes') or 0) for x in senders),
        }

    def announcement_active(self):
        """True se un altro producer (es. annuncio via API go2rtc) sta usando lo
        stream: in quel caso non re-iniettiamo il canale, perche' go2rtc
        Play() fermerebbe l'annuncio in corso."""
        st = self.go2rtc_state()
        return bool(st and st['foreign'])

    def drop_live(self):
        """Chiude le connessioni del canale: il keeper lo riapre."""
        for c in list(self._live_conns):
            try:
                c.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass

    def _post_live(self):
        url = 'http://%s:%d/live.wav' % (MY_IP, self.port)
        try:
            urllib.request.urlopen(urllib.request.Request(
                '%s/api/ffmpeg?dst=%s&file=%s' % (GO2RTC, self.stream, url),
                method='POST'), timeout=60).read()
        except Exception as e:
            log.warning('%s: keeper: POST go2rtc non riuscito (%s)', self.name, e)

    def live_keeper(self):
        failures = 0        # tentativi di (ri)iniezione senza aggancio
        misses = 0          # controlli consecutivi senza sender verso la camera
        last_check = 0.0
        last_forced = 0.0
        stale_warned = False
        while True:
            try:
                if self._live_conns:
                    failures = 0
                    # duplicate detection: piu' di una connessione = audio sovrapposto
                    if len(self._live_conns) > 1:
                        log.warning('%s: %d connessioni live (rischio sovrapposizione!)',
                                    self.name, len(self._live_conns))
                    # Una connessione aperta non basta: l'audio arriva alla camera
                    # solo se il suo sender e' agganciato al producer live.
                    if TALKBACK_CHECK > 0 and time.time() - last_check >= TALKBACK_CHECK:
                        last_check = time.time()
                        st = self.go2rtc_state()
                        if st is None or st['talkback']:
                            misses = 0
                            stale_warned = False
                        elif st['stale']:
                            # riaprire non serve: la camera rifiuta un nuovo SETUP
                            misses = 0
                            if not stale_warned:
                                stale_warned = True
                                log.warning("%s: talkback agganciato a una traccia ferma: "
                                            "l'audio non arriva alla camera e riaprire il canale "
                                            "non serve (la camera rifiuta un nuovo SETUP); "
                                            "riavviare go2rtc (frigate)", self.name)
                        else:
                            # nessun sender: dopo un riavvio di go2rtc il canale di
                            # ritorno si aggancia in 15-20 s, prima non si tocca nulla
                            misses += 1
                            if (misses >= TALKBACK_PATIENCE
                                    and time.time() - last_forced >= TALKBACK_REOPEN_EVERY):
                                last_forced = time.time()
                                log.warning('%s: nessun sender verso la camera dopo %d '
                                            'controlli (live=%s): riapertura del canale',
                                            self.name, misses, st['live'])
                                self.drop_live()
                                misses = 0
                    time.sleep(KEEPER_POLL)
                elif self.announcement_active():
                    # un annuncio (altro producer) usa lo stream: aspetto, perche'
                    # la re-iniezione lo interromperebbe
                    time.sleep(KEEPER_POLL)
                else:
                    failures += 1
                    if failures == KEEPER_WARN_AFTER:
                        log.warning('%s: canale live non agganciato dopo %d tentativi: '
                                    'talkback bloccato? riavviare go2rtc (frigate)',
                                    self.name, failures)
                    log.info('%s: (ri)apertura canale live -> %s', self.name, self.stream)
                    threading.Thread(target=self._post_live, daemon=True).start()
                    time.sleep(KEEPER_RETRY if failures < KEEPER_WARN_AFTER else 30.0)
            except Exception as e:
                log.warning('%s: keeper: %s', self.name, e)
                time.sleep(KEEPER_POLL)

    def status_ticker(self):
        while True:
            time.sleep(1)
            if self.playing and not self.paused:
                self.send_stat('STMt', self.elapsed_ms())


def find_player(name):
    for p in PLAYERS_OBJ.values():
        if name.upper() in (p.name.upper(), p.stream.upper()):
            return p
    return None


class AnnounceError(Exception):
    def __init__(self, status, msg):
        super().__init__(msg)
        self.status = status


def fetch_audio(url):
    if not url.lower().startswith(('http://', 'https://')):
        raise AnnounceError(400, 'url deve essere http(s)')
    try:
        req = urllib.request.Request(
            url, headers={'User-Agent': 'lms-reolink-bridge/%s' % VERSION})
        with urllib.request.urlopen(req, timeout=10) as r:
            raw = r.read(ANNOUNCE_MAX_BYTES + 1)
    except Exception as e:
        raise AnnounceError(502, 'download non riuscito: %s' % e)
    if len(raw) > ANNOUNCE_MAX_BYTES:
        raise AnnounceError(413, 'audio troppo grande (max %d MB)'
                            % (ANNOUNCE_MAX_BYTES // (1024 * 1024)))
    return raw


def decode_announcement(raw):
    """Audio qualsiasi (WAV/MP3/OGG/...) -> PCM 24 kHz mono s16le con ffmpeg."""
    try:
        p = subprocess.run(
            ['ffmpeg', '-loglevel', 'error', '-i', 'pipe:0', '-vn',
             '-ar', '24000', '-ac', '1', '-f', 's16le', 'pipe:1'],
            input=raw, capture_output=True, timeout=30)
    except subprocess.TimeoutExpired:
        raise AnnounceError(502, 'decodifica troppo lenta')
    if p.returncode != 0:
        raise AnnounceError(422, 'audio non decodificabile: %s'
                            % p.stderr.decode('utf-8', 'replace').strip()[-200:])
    pcm = p.stdout[:int(ANNOUNCE_MAX_SEC * RATE)]
    if not pcm:
        raise AnnounceError(422, 'audio vuoto')
    return pcm


def api_status():
    out = {}
    for p in PLAYERS_OBJ.values():
        with p._ann_lock:
            active, queued = p._ann_cur is not None, len(p._ann_q)
        out[p.name] = {
            'stream': p.stream, 'live_conns': len(p._live_conns),
            'playing': p.playing, 'paused': p.paused, 'volume': round(p.vol, 3),
            'announce_active': active, 'announce_queued': queued,
            'go2rtc': p.go2rtc_state(),
        }
    return {'version': VERSION, 'players': out}


class ApiHandler(BaseHTTPRequestHandler):
    """POST /announce?cams=CAM01,CAM02&url=<audio>  (oppure body audio)
       GET  /status"""
    server_version = 'lms-reolink-bridge/' + VERSION
    timeout = 60

    def _json(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.split('?')[0] == '/status':
            self._json(200, api_status())
        else:
            self._json(404, {'ok': False, 'error': 'not found'})

    def do_POST(self):
        path, _, qs = self.path.partition('?')
        if path != '/announce':
            self._json(404, {'ok': False, 'error': 'not found'})
            return
        q = parse_qs(qs)
        names = [c.strip() for c in
                 (q.get('cams') or q.get('cam') or [''])[0].split(',') if c.strip()]
        if not names:
            self._json(400, {'ok': False, 'error': 'cams= richiesto'})
            return
        volume = ANNOUNCE_VOLUME
        if q.get('volume'):
            try:
                volume = float(q['volume'][0])
            except ValueError:
                volume = -1.0
            if not 0.0 <= volume <= 1.5:
                self._json(400, {'ok': False, 'error': 'volume deve essere 0..1.5'})
                return
        url = (q.get('url') or [''])[0].strip()
        try:
            if url:
                raw = fetch_audio(url)
            else:
                n = int(self.headers.get('Content-Length') or 0)
                if n > ANNOUNCE_MAX_BYTES:
                    raise AnnounceError(413, 'audio troppo grande')
                raw = self.rfile.read(n) if n > 0 else b''
                if len(raw) > ANNOUNCE_MAX_BYTES:
                    raise AnnounceError(413, 'audio troppo grande')
                if not raw:
                    raise AnnounceError(400, 'nessun audio: usare url= o un body audio')
            pcm = decode_announcement(raw)
        except AnnounceError as e:
            self._json(e.status, {'ok': False, 'error': str(e)})
            return
        label = os.path.basename(urlparse(url).path) or 'body'
        results, unknown = {}, []
        for name in names:
            pl = find_player(name)
            if pl is None:
                unknown.append(name)
                continue
            queued = pl.enqueue_announce(pcm, label, volume)
            results[pl.name] = {'queued': queued, 'live': bool(pl._live_conns),
                             'pending': len(pl._ann_q)}
        code = 200 if results else 404
        self._json(code, {'ok': bool(results), 'duration': round(len(pcm) / RATE, 2),
                          'results': results, 'unknown': unknown})
        log.info('annuncio %s (%.1f s): %s%s', label, len(pcm) / RATE,
                 {k: v['queued'] for k, v in results.items()},
                 ' ignoto: %s' % unknown if unknown else '')

    def log_message(self, fmt, *args):
        log.info('api: %s', fmt % args)


def start_api(port=None):
    srv = ThreadingHTTPServer((API_BIND, API_PORT if port is None else port), ApiHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log.info('API annunci su %s:%d (POST /announce, GET /status)',
             API_BIND, srv.server_address[1])
    return srv


def main():
    global MY_IP
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect((LMS_HOST, LMS_PORT))
        MY_IP = s.getsockname()[0]
    finally:
        s.close()
    log.info('bridge v%s: LMS=%s:%s go2rtc=%s ip=%s players=%d',
             VERSION, LMS_HOST, LMS_PORT, GO2RTC, MY_IP, len(PLAYERS))
    if API_PORT:
        try:
            start_api()
        except OSError as e:
            log.error('API annunci non avviata sulla porta %d: %s', API_PORT, e)
    for cfg in PLAYERS:
        pl = CamPlayer(*cfg)
        threading.Thread(target=pl.connect, daemon=True).start()
        # iniezioni scaglionate: SETUP simultanei verso piu' camere
        # vengono rifiutati dalle Reolink
        time.sleep(2.0)
    while True:
        time.sleep(60)


if __name__ == '__main__':
    main()
