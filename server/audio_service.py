import io
import os
import re
import math
import time
import wave
import array
import base64
import struct
import tempfile
import threading
import subprocess
from typing import Dict, Tuple, Optional

try:
    import winsound
except ImportError:
    winsound = None  # Non-Windows fallback

SAMPLE_RATE = 22050
_VOICE_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "data",
    "voice",
)
_wav_cache: Dict[Tuple[str, str, bool], bytes] = {}
_clip_cache: Dict[str, Tuple[float, Optional[bytes]]] = {}
_cache_lock = threading.Lock()
_play_lock = threading.Lock()
_last_host_play: Dict[str, float] = {}


def _format_token_for_speech(token_id: str) -> str:
    """Turn 'A-042' into 'A, zero four two' so SAPI pronounces each character cleanly."""
    clean = re.sub(r"[^A-Za-z0-9]", " ", (token_id or "").upper()).strip()
    digit_words = {
        "0": "zero",
        "1": "one",
        "2": "two",
        "3": "three",
        "4": "four",
        "5": "five",
        "6": "six",
        "7": "seven",
        "8": "eight",
        "9": "nine",
    }
    parts = []
    for ch in clean:
        if ch == " ":
            continue
        if ch in digit_words:
            parts.append(digit_words[ch])
        else:
            parts.append(f"{ch},")
    return " ".join(parts) if parts else "next token"


def _tone_pcm(freq: float, duration_sec: float, volume: float = 0.55, decay: float = 4.0) -> bytes:
    """Generate 16-bit mono PCM sine chime with smooth attack & exponential decay."""
    nframes = int(SAMPLE_RATE * duration_sec)
    buf = bytearray()
    attack_frames = max(1, int(SAMPLE_RATE * 0.012))
    for i in range(nframes):
        t = i / SAMPLE_RATE
        env = math.exp(-decay * t)
        if i < attack_frames:
            env *= i / attack_frames
        # Slight 2nd harmonic warmth for crisp airport/hospital bell timbre
        sample = math.sin(2.0 * math.pi * freq * t) * 0.85 + math.sin(4.0 * math.pi * freq * t) * 0.15
        val = int(max(-32767, min(32767, sample * env * volume * 32767)))
        buf.extend(struct.pack("<h", val))
    return bytes(buf)


def _silence_pcm(duration_sec: float) -> bytes:
    return b"\x00\x00" * int(SAMPLE_RATE * duration_sec)


def _generate_chime_pcm(urgent: bool = False) -> bytes:
    if urgent:
        # Sharp high-attention double tri-tone alert for final 10% grace recall
        pulse = (
            _tone_pcm(1174.66, 0.14, volume=0.72, decay=5.5)
            + _tone_pcm(1567.98, 0.18, volume=0.75, decay=4.5)
        )
        return pulse + _silence_pcm(0.06) + pulse + _silence_pcm(0.08)

    # Classic pleasant 2-tone Ding-Dong (C6 -> G5)
    return (
        _tone_pcm(1046.50, 0.24, volume=0.60, decay=4.8)
        + _tone_pcm(783.99, 0.42, volume=0.62, decay=3.6)
        + _silence_pcm(0.08)
    )


def _extract_pcm_from_wav(wav_bytes: bytes) -> Optional[bytes]:
    try:
        with wave.open(io.BytesIO(wav_bytes), "rb") as w:
            if w.getnchannels() == 1 and w.getsampwidth() == 2 and w.getframerate() == SAMPLE_RATE:
                return w.readframes(w.getnframes())
    except Exception:
        pass
    return None


def _trim_normalize_fade_pcm(pcm_bytes: bytes, target_rms: float = 3500.0) -> bytes:
    """Trim leading/trailing digital silence, RMS-normalize loudness, and apply 15ms edge fades."""
    if not pcm_bytes:
        return b""
    samples = array.array("h")
    samples.frombytes(pcm_bytes)
    n = len(samples)
    if n == 0:
        return b""

    threshold = 150
    first = 0
    while first < n and abs(samples[first]) <= threshold:
        first += 1
    if first >= n:
        return b""

    last = n - 1
    while last > first and abs(samples[last]) <= threshold:
        last -= 1

    pad = int(0.015 * SAMPLE_RATE)
    start_idx = max(0, first - pad)
    end_idx = min(n, last + 1 + pad)
    seg = samples[start_idx:end_idx]
    seg_len = len(seg)
    if seg_len == 0:
        return b""

    sq_sum = 0.0
    max_abs = 1
    for s in seg:
        sq_sum += s * s
        a = abs(s)
        if a > max_abs:
            max_abs = a
    rms = math.sqrt(sq_sum / seg_len)
    gain = min(target_rms / rms, 28000.0 / max_abs) if rms > 1.0 else 1.0

    fade_n = min(int(0.015 * SAMPLE_RATE), seg_len // 4)
    out = array.array("h")
    for idx, s in enumerate(seg):
        val = s * gain
        if fade_n > 0:
            if idx < fade_n:
                val *= idx / fade_n
            elif idx >= seg_len - fade_n:
                val *= (seg_len - 1 - idx) / fade_n
        ival = int(max(-32767, min(32767, val)))
        out.append(ival)
    return out.tobytes()


def _load_voice_clip_pcm(filename: str) -> Optional[bytes]:
    """Load and cache raw 22.05kHz mono PCM from data/voice/<filename>, auto-refreshing if file changes."""
    clip_path = os.path.join(_VOICE_DIR, filename)
    disk_mtime = os.path.getmtime(clip_path) if os.path.exists(clip_path) else -1.0

    with _cache_lock:
        cached = _clip_cache.get(filename)
        if cached is not None and cached[0] == disk_mtime:
            return cached[1]

    pcm = None
    if disk_mtime >= 0.0:
        try:
            with open(clip_path, "rb") as f:
                pcm = _extract_pcm_from_wav(f.read())
        except Exception as exc:
            print(f"[QUENEXX AUDIO] Failed loading clip {filename}: {exc}")

    with _cache_lock:
        if cached is not None and cached[0] != disk_mtime:
            _wav_cache.clear()
        _clip_cache[filename] = (disk_mtime, pcm)
    return pcm


def _format_counter_number_for_speech(counter_name: str) -> str:
    """Convert 'Counter 1' -> 'one' or '1' since phrase_proceed.wav already ends with 'counter'."""
    clean = (counter_name or "1").strip()
    stripped = re.sub(r"^\s*counter\b[\s:-]*", "", clean, flags=re.IGNORECASE).strip()
    target = stripped or clean
    digit_words = {
        "0": "zero", "1": "one", "2": "two", "3": "three", "4": "four",
        "5": "five", "6": "six", "7": "seven", "8": "eight", "9": "nine",
        "10": "ten", "11": "eleven", "12": "twelve",
    }
    return digit_words.get(target, target)


def _assemble_clips_for_code(code: str, char_gap_sec: float = 0.05, alpha_digit_gap_sec: float = 0.08) -> Optional[bytes]:
    """Assemble recorded digit/letter WAV clips for an alphanumeric code like 'A-042' or '1'."""
    clean = re.sub(r"[^A-Za-z0-9]", "", (code or "").upper())
    if not clean:
        return None

    parts = []
    prev_is_alpha = False
    for idx, ch in enumerate(clean):
        if ch.isdigit():
            rel_path = os.path.join("digits", f"{ch}.wav")
        elif "A" <= ch <= "Z":
            rel_path = os.path.join("letters", f"{ch}.wav")
        else:
            return None

        clip_pcm = _load_voice_clip_pcm(rel_path)
        if not clip_pcm:
            return None

        if idx > 0:
            gap = alpha_digit_gap_sec if (prev_is_alpha and ch.isdigit()) else char_gap_sec
            parts.append(_silence_pcm(gap))
        parts.append(clip_pcm)
        prev_is_alpha = ch.isalpha()

    return b"".join(parts)


def _synthesize_sapi_pcm(spoken_text: str, rate: int = 0) -> Optional[bytes]:
    """Synthesize spoken announcement using Windows Microsoft Zira Desktop (22.05kHz 16-bit mono)."""
    if os.name != "nt":
        return None
    tmp_path = None
    try:
        fd, tmp_path = tempfile.mkstemp(suffix=".wav", prefix="quenexx_tts_")
        os.close(fd)
        safe_text = spoken_text.replace('"', "").replace("`", "").replace("$", "")
        ps_script = (
            '$v = New-Object -ComObject SAPI.SpVoice; '
            '$z = $v.GetVoices() | Where-Object { $_.GetDescription() -like "*Zira*" } | Select-Object -First 1; '
            'if ($z) { $v.Voice = $z }; '
            '$v.Volume = 100; '
            f'$v.Rate = {int(rate)}; '
            '$fs = New-Object -ComObject SAPI.SpFileStream; '
            f'$fs.Open("{tmp_path}", 3, $false); '
            '$v.AudioOutputStream = $fs; '
            f'$v.Speak("{safe_text}"); '
            '$fs.Close()'
        )
        encoded = base64.b64encode(ps_script.encode("utf-16le")).decode("ascii")
        res = subprocess.run(
            ["powershell", "-NoProfile", "-EncodedCommand", encoded],
            capture_output=True,
            timeout=8,
        )
        if res.returncode == 0 and os.path.exists(tmp_path):
            with open(tmp_path, "rb") as f:
                raw_wav = f.read()
            pcm = _extract_pcm_from_wav(raw_wav)
            if pcm:
                return _trim_normalize_fade_pcm(pcm, target_rms=3500.0)
    except Exception as exc:
        print(f"[QUENEXX AUDIO TTS] Fallback to chime only: {exc}")
    finally:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except Exception:
                pass
    return None


def _scale_pcm_volume(pcm_bytes: bytes, gain: float = 1.22) -> bytes:
    """Apply clean headroom-safe gain so short spoken counter numbers cut through clearly."""
    if not pcm_bytes or abs(gain - 1.0) < 0.01:
        return pcm_bytes
    samples = array.array("h")
    samples.frombytes(pcm_bytes)
    max_abs = max((abs(s) for s in samples), default=1)
    safe_gain = min(gain, 30500.0 / max(1, max_abs))
    out = array.array("h", (int(max(-32767, min(32767, s * safe_gain))) for s in samples))
    return out.tobytes()


def build_announcement_wav(token_id: str, counter_name: str, urgent: bool = False) -> bytes:
    """Build (and cache) WAV bytes stitching user's recorded phrases & digit/letter bank."""
    clean_tok = (token_id or "TOKEN").strip().upper()
    clean_counter = (counter_name or "Counter 1").strip()
    cache_key = (clean_tok, clean_counter, bool(urgent))

    with _cache_lock:
        if cache_key in _wav_cache:
            return _wav_cache[cache_key]

    spoken_tok = _format_token_for_speech(clean_tok)
    spoken_counter_num = _format_counter_number_for_speech(clean_counter)

    chime_pcm = _generate_chime_pcm(urgent=urgent)
    intro_pcm = _load_voice_clip_pcm("phrase_intro.wav")
    fast_proceed_pcm = _load_voice_clip_pcm("phrase_proceed_fast.wav") if urgent else None
    proceed_pcm = fast_proceed_pcm or _load_voice_clip_pcm("phrase_proceed.wav")

    if intro_pcm and proceed_pcm:
        token_pcm = _assemble_clips_for_code(clean_tok) or _synthesize_sapi_pcm(spoken_tok, rate=-1) or b""
        raw_counter_code = re.sub(r"^\s*counter\b[\s:-]*", "", clean_counter, flags=re.IGNORECASE).strip()
        digit_match = re.search(r"(\d+)", raw_counter_code or clean_counter)
        counter_code = (
            raw_counter_code
            if re.fullmatch(r"[A-Za-z0-9\s-]+", raw_counter_code or "")
            else (digit_match.group(1) if digit_match else "")
        )
        raw_counter_pcm = (
            (_assemble_clips_for_code(counter_code) if counter_code else None)
            or _synthesize_sapi_pcm(spoken_counter_num, rate=-1)
            or b""
        )
        counter_pcm = _scale_pcm_volume(raw_counter_pcm, gain=1.22)
        parts = [
            chime_pcm,
            intro_pcm,
            _silence_pcm(0.08),
            token_pcm,
            _silence_pcm(0.14),
            proceed_pcm,
            _silence_pcm(0.22),
            counter_pcm,
            _silence_pcm(0.35),
        ]
        combined_pcm = b"".join(parts)
    else:
        if urgent:
            spoken_text = f"Urgent final call! Token {spoken_tok}, please report immediately to {clean_counter}!"
        else:
            spoken_text = f"Attention please! Token {spoken_tok}, please proceed to {clean_counter}."
        voice_pcm = _synthesize_sapi_pcm(spoken_text) or b""
        combined_pcm = chime_pcm + voice_pcm

    out_buf = io.BytesIO()
    with wave.open(out_buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(SAMPLE_RATE)
        w.writeframes(combined_pcm)

    wav_bytes = out_buf.getvalue()
    with _cache_lock:
        if len(_wav_cache) > 120:
            _wav_cache.clear()
        _wav_cache[cache_key] = wav_bytes
    return wav_bytes


def play_announcement_on_host_async(token_id: str, counter_name: str, urgent: bool = False, force: bool = False) -> None:
    """Play the chime + voice announcement once on the host speaker without collision or echo."""
    if os.getenv("QUENEXX_HOST_AUDIO", "true").lower() == "false":
        return
    if winsound is None:
        return

    now_ts = time.time()
    dedup_k = f"{token_id}_{counter_name}_{urgent}"
    with _cache_lock:
        if not force and (now_ts - _last_host_play.get(dedup_k, 0.0) < 9.0):
            return
        _last_host_play[dedup_k] = now_ts

    def _worker() -> None:
        try:
            wav_bytes = build_announcement_wav(token_id, counter_name, urgent=urgent)
            if force:
                try:
                    winsound.PlaySound(None, 0)
                except Exception:
                    pass
            with _play_lock:
                winsound.PlaySound(wav_bytes, winsound.SND_MEMORY)
        except Exception as exc:
            print(f"[QUENEXX HOST AUDIO] Playback skipped: {exc}")

    threading.Thread(target=_worker, daemon=True).start()
