#!/usr/bin/env python3
"""LIDA "Günün sorusu" göndericisi: zamanı gelen kayıtlara Live Activity başlatma push'u yollar.

Firestore'a yönetici olarak değil, Firebase kullanıcısı SENDER_UID olarak bağlanır: güvenlik kuralları ona yalnız
pushTargets'ı açar, kullanıcı yedeklerine (users) erişemez. Servis hesabının hiçbir IAM rolü olmamalı.

Yalnız standart kütüphane + openssl + curl (HTTP/2). Depo ve çalışma günlükleri herkese açık:
token, uid, anahtar ya da proje kimliği hiçbir çıktıya yazılmaz; yalnız sayı aralıkları ve APNs reason adları.

    python3 send.py --check      kimlik bilgilerini dener, hiçbir şey yazmaz ve göndermez
    python3 send.py --dry-run    kayıtları okur, ne yapılacağını sayar
    python3 send.py --send       gönderir
"""
import argparse
import base64
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

UTC = timezone.utc
MAX_TARGETS = 3000        # bir çalışmada okunacak en çok kayıt
PAGE_SIZE = 300
BATCH_SIZE = 100          # birlikte ayrılıp gönderilen kayıt; çökme olursa kayıp bununla sınırlı
TIME_BUDGET = 9 * 60      # saniye; sonrasında yeni grup başlamaz (iş zaman aşımı 15 dk)
CURL_TIMEOUT = 75
CONNECT_TIMEOUT, TRANSFER_TIMEOUT = 10, 30   # istek başına saniye
RETRY_DELAY = timedelta(minutes=5)     # geçici hatada sonraki çalışma alsın
CORRUPT_DELAY = timedelta(hours=24)    # bozuk kayıt sıranın başını tıkamasın
WINDOW_START, WINDOW_END = 10, 22      # yerel saat

APNS_HOST = "https://api.push.apple.com"
SENDER_UID = "lida-push-sender"   # Firestore kurallarındaki adla aynı olmalı
CUSTOM_TOKEN_AUDIENCE = ("https://identitytoolkit.googleapis.com/"
                         "google.identity.identitytoolkit.v1.IdentityToolkit")
SIGN_IN_URL = "https://identitytoolkit.googleapis.com/v1/accounts:signInWithCustomToken"
WRITE_WORKERS = 8
FIRESTORE_URL = "https://firestore.googleapis.com/v1/"
TOPIC_SUFFIX = ".push-type.liveactivity"

# 400: token ya da topic geçersiz. Topic yanlışsa herkeste çıkar; bu yüzden ancak aynı çalışmada
# en az bir gönderim başarılıysa silinir. 410 (Unregistered, ExpiredToken) her zaman silinir.
INVALID_REASONS = {"BadDeviceToken", "DeviceTokenNotForTopic"}
# Anahtar/kimlik hatası: hiçbir cihaza özgü değildir, gönderilmemiş sayılıp geri alınır.
AUTH_REASONS = {"InvalidProviderToken", "ExpiredProviderToken", "MissingProviderToken"}
ALL_INVALID_MINIMUM = 5

NOT_SENT = (0, "Baglanti")   # bağlantı kurulamadı, istek çıkmadı
NO_ANSWER = (0, "YanitYok")  # istek çıkmış olabilir; çift gönderim olmasın diye gönderilmiş sayılır
CURL_NOT_CONNECTED = {5, 6, 7, 35}  # vekil/ad çözme, bağlanma, TLS el sıkışması
CURL_TIMED_OUT = 28

TOKEN_RE = re.compile(r"[0-9a-f]{64,400}")
TIMESTAMP_RE = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z")
RESULT_RE = re.compile(r"^(\d+) (\d{3}) (\d+) ([\d.]+) (\d+) (\d+)\s*$", re.M)
FIXED_ZONE_RE = re.compile(r"(?:GMT|UTC)([+-])(\d{1,2})(?::?(\d{2}))?")
LEGACY_ZONES = ("Asia/Calcutta", "Asia/Katmandu")  # iOS bu eski adları da verir


class SendError(Exception):
    """Metni günlükte görünebilen hata; içine gizli değer, uid ya da token konmaz."""


# --- Saat formülü (uygulamayla ortak sözleşme) ---------------------------------------------

def slot_minute(uid, day):
    """Yerel gün içindeki gönderim dakikası, 600...1259 (10:00-20:59)."""
    digest = hashlib.sha256(f"{uid}|{day.isoformat()}".encode("utf-8")).digest()
    return 600 + int.from_bytes(digest[:8], "big") % 660


def load_zone(name):
    """IANA adı ya da iOS'un verebildiği "GMT+0300" gibi sabit ofset."""
    match = FIXED_ZONE_RE.fullmatch(name)
    if not match:
        return ZoneInfo(name)
    offset = timedelta(hours=int(match[2]), minutes=int(match[3] or 0))
    if offset > timedelta(hours=18):
        raise ValueError("ofset")
    return timezone(-offset if match[1] == "-" else offset)


def local_instant(day, hour, minute, zone):
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=zone).astimezone(UTC)


def slot_time(uid, day, zone):
    hour, minute = divmod(slot_minute(uid, day), 60)
    return local_instant(day, hour, minute, zone)


def next_slot(uid, zone, now):
    """Şimdiden sonraki ilk gönderim anı: bugününki geçmediyse bugün, geçtiyse yarın."""
    today = now.astimezone(zone).date()
    slot = slot_time(uid, today, zone)
    return slot if slot > now else slot_time(uid, today + timedelta(days=1), zone)


def parse_time(text):
    match = TIMESTAMP_RE.fullmatch(text)
    if not match:
        raise ValueError("timestamp")
    micros = int((match[2] or "0")[:6].ljust(6, "0"))
    return datetime.fromisoformat(match[1]).replace(microsecond=micros, tzinfo=UTC)


def format_time(moment):
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


# --- Kayıt başına karar --------------------------------------------------------------------

class Plan:
    """Bir kayıt için yapılacak iş: send, shift, expired, unsupported ya da corrupt."""

    def __init__(self, action, name, update_time, next_send=None, token=None,
                 day=None, zone=None):
        self.action = action
        self.name = name
        self.update_time = update_time
        self.next_send = next_send
        self.token = token
        self.day = day
        self.zone = zone


def plan_for(document, now, zones=load_zone):
    """Belgeyi değerlendirir. Adı ya da updateTime'ı yoksa None (güvenle yazılamaz)."""
    try:
        name, update_time = document["name"], document["updateTime"]
        if not (isinstance(name, str) and isinstance(update_time, str)):
            return None
    except (KeyError, TypeError):
        return None
    try:
        fields = document["fields"]
        if parse_time(fields["activeUntil"]["timestampValue"]) < now:
            return Plan("expired", name, update_time)
        uid = name.rsplit("/", 1)[1]
        token = fields["token"]["stringValue"]
        env = fields["env"]["stringValue"]
        if isinstance(env, str) and env != "production":
            return Plan("unsupported", name, update_time)
        planned = parse_time(fields["nextSendAt"]["timestampValue"])
        if not TOKEN_RE.fullmatch(token) or env != "production":
            raise ValueError("alan")
        zone = zones(fields["tz"]["stringValue"])
        local = now.astimezone(zone)
        today = local.date()
        in_window = WINDOW_START <= local.hour < WINDOW_END
        # Başka bir yerel günün planı çok geç kalmıştır: göndermeden sonraki saate kaydır.
        if not in_window or planned.astimezone(zone).date() != today:
            return Plan("shift", name, update_time, next_slot(uid, zone, now))
        tomorrow = slot_time(uid, today + timedelta(days=1), zone)
        return Plan("send", name, update_time, tomorrow, token, today, zone)
    except Exception:  # bozuk alan ya da saat dilimi tek kaydı etkiler, çalışmayı düşürmez
        return Plan("corrupt", name, update_time, now + CORRUPT_DELAY)


def build_payload(day, zone, now):
    return {"aps": {
        "timestamp": int(now.timestamp()),
        "event": "start",
        "attributes-type": "QuizActivityAttributes",
        "attributes": {"day": day.isoformat(), "sticker": "❓"},
        "content-state": {"wordID": "", "prompt": "", "options": [], "correctIndex": 0},
        "stale-date": int(local_instant(day + timedelta(days=1), 0, 0, zone).timestamp()),
        "alert": {
            "title": {"loc-key": "Günün sorusu"},
            "body": {"loc-key": "Bugünkü kelimenin anlamını biliyor musun?"},
            "sound": "default",
        },
    }}


# --- JWT -----------------------------------------------------------------------------------

def b64url(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def normalize_pem(text):
    r"""Secret'a yalnız base64 satırları ya da \n'li tek satır yapıştırıldıysa PEM'e tamamlar."""
    text = text.strip().strip('"').replace("\\n", "\n").replace("\r", "").strip()
    if "-----BEGIN" in text:
        return text + "\n"
    body = "".join(text.split())
    lines = [body[i:i + 64] for i in range(0, len(body), 64)]
    return "\n".join(["-----BEGIN PRIVATE KEY-----", *lines, "-----END PRIVATE KEY-----", ""])


def der_to_raw(der):
    """ECDSA P-256 imzası: DER SEQUENCE(r, s) -> 64 bayt r||s."""
    def integer(data):
        if len(data) < 3 or data[0] != 0x02 or not 0 < data[1] <= len(data) - 2:
            raise SendError("ES256 imzası okunamadı")
        value = data[2:2 + data[1]].lstrip(b"\0")
        if len(value) > 32:
            raise SendError("APNS_P8 bir P-256 anahtarı değil")
        return value.rjust(32, b"\0"), data[2 + data[1]:]

    if len(der) < 8 or der[0] != 0x30 or der[1] != len(der) - 2:
        raise SendError("ES256 imzası okunamadı (APNS_P8 bir P-256 anahtarı olmalı)")
    r, rest = integer(der[2:])
    s, rest = integer(rest)
    if rest:
        raise SendError("ES256 imzası okunamadı")
    return r + s


def openssl_sign(pem, data, label):
    """SHA-256 ile imzalar. Anahtar yalnız 0600 geçici dosyada durur, hemen silinir."""
    descriptor, path = tempfile.mkstemp(prefix="lida-")  # mkstemp: 0600
    try:
        with os.fdopen(descriptor, "w", encoding="ascii", newline="\n") as file:
            file.write(pem)
        result = subprocess.run(["openssl", "dgst", "-sha256", "-sign", path, "-binary"],
                                input=data, capture_output=True, timeout=30)
    except UnicodeEncodeError:
        raise SendError(f"{label}: anahtar metni bozuk") from None
    except (OSError, subprocess.TimeoutExpired):
        raise SendError("openssl çalıştırılamadı") from None
    finally:
        os.unlink(path)
    if result.returncode or not result.stdout:
        raise SendError(f"{label}: openssl anahtarla imzalayamadı")
    return result.stdout


def make_jwt(header, claims, pem, label, raw_ecdsa=False):
    signing_input = ".".join(b64url(json.dumps(part, separators=(",", ":")).encode("utf-8"))
                             for part in (header, claims))
    signature = openssl_sign(pem, signing_input.encode("ascii"), label)
    return signing_input + "." + b64url(der_to_raw(signature) if raw_ecdsa else signature)


# --- Ayarlar -------------------------------------------------------------------------------

def env_value(name):
    value = os.environ.get(name, "").strip()
    if not value:
        raise SendError(f"{name} tanımlı değil")
    return value


def apns_settings():
    """(jwt, topic) döndürür; JWT çalışma başına bir kez üretilir."""
    key_id, team_id = env_value("APNS_KEY_ID"), env_value("APPLE_TEAM_ID")
    for name, value in (("APNS_KEY_ID", key_id), ("APPLE_TEAM_ID", team_id)):
        if not re.fullmatch(r"[A-Z0-9]{10}", value):
            raise SendError(f"{name} 10 büyük harf/rakam olmalı")
    topic = env_value("APNS_TOPIC")
    if not re.fullmatch(r"[A-Za-z0-9.-]+", topic):
        raise SendError("APNS_TOPIC geçersiz")
    if not topic.endswith(TOPIC_SUFFIX):
        topic += TOPIC_SUFFIX
    token = make_jwt({"alg": "ES256", "kid": key_id}, {"iss": team_id, "iat": int(time.time())},
                     normalize_pem(env_value("APNS_P8")), "APNS_P8", raw_ecdsa=True)
    return token, topic


def firebase_id_token():
    """Servis hesabının imzaladığı özel belirteçle SENDER_UID olarak girer."""
    try:
        account = json.loads(env_value("GCP_SA_JSON"))
        email, key = account["client_email"], account["private_key"]
        if not (isinstance(email, str) and isinstance(key, str)):
            raise TypeError
    except (ValueError, KeyError, TypeError):
        raise SendError("GCP_SA_JSON, indirilen JSON dosyasının tamamı olmalı") from None
    now = int(time.time())
    assertion = make_jwt({"alg": "RS256", "typ": "JWT"},
                         {"iss": email, "sub": email, "aud": CUSTOM_TOKEN_AUDIENCE,
                          "iat": now, "exp": now + 600, "uid": SENDER_UID},
                         normalize_pem(key), "GCP_SA_JSON")
    headers = {"Content-Type": "application/json",
               # API anahtarı iOS uygulamasına kısıtlanırsa gerekir.
               "X-Ios-Bundle-Identifier": env_value("APNS_TOPIC").removesuffix(TOPIC_SUFFIX)}
    answer = http_post(f"{SIGN_IN_URL}?key={urllib.parse.quote(env_value('FIREBASE_API_KEY'), safe='')}",
                       json.dumps({"token": assertion, "returnSecureToken": True}).encode("utf-8"),
                       headers, "Firebase girişi")
    token = answer.get("idToken") if isinstance(answer, dict) else None
    if not token:
        raise SendError("Firebase girişi kimlik belirteci vermedi")
    return token


# --- Google HTTP ---------------------------------------------------------------------------

class HttpError(SendError):
    """`status`: Google'ın hata adı (ör. FAILED_PRECONDITION); bilinmiyorsa boş."""

    def __init__(self, message, status="", retried=False):
        super().__init__(message)
        self.status = status
        self.retried = retried   # önceki denemenin yanıtı kaybolmuş ama işlenmiş olabilir


def error_status(data):
    """Hata yanıtından yalnız büyük harfli durum adı; ayrıntı günlüğe geçmez."""
    try:
        answer = json.loads(data)
        if isinstance(answer, list):   # runQuery ve batchGet hatayı dizi içinde döndürür
            answer = answer[0]
        status = answer["error"]["status"]
        return status if re.fullmatch(r"[A-Z_]{1,40}", status) else ""
    except (ValueError, KeyError, TypeError, IndexError):
        return ""


def http_post(url, body, headers, label, attempts=3):
    """JSON döndürür. Yeniden deneme güvenli: bütün yazmalar updateTime önkoşullu."""
    problem, status = "bağlantı hatası", ""
    for attempt in range(attempts):
        if attempt:
            time.sleep(2 ** attempt)
        try:
            request = urllib.request.Request(url, data=body, headers=headers, method="POST")
            with urllib.request.urlopen(request, timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            problem = f"HTTP {error.code}"
            try:
                status = error_status(error.read(10_000))
            except OSError:
                status = ""
            error.close()
            if error.code != 429 and error.code < 500:
                break
        except (OSError, ValueError):  # URLError ve zaman aşımı OSError'dır
            problem, status = "bağlantı hatası", ""
    raise HttpError(f"{label}: {problem}", status, retried=attempt > 0)


class Firestore:
    def __init__(self, project, access_token, post=http_post):
        if not re.fullmatch(r"[a-z0-9-]+", project):
            raise SendError("FIREBASE_PROJECT_ID geçersiz")
        self.documents = f"projects/{project}/databases/(default)/documents"
        self.headers = {"Authorization": f"Bearer {access_token}",
                        "Content-Type": "application/json"}
        self.post = post
        self.problems = []   # yalnız bir kısmı yazılamayan gruplar; main hata olarak bildirir

    def call(self, method, body):
        return self.post(f"{FIRESTORE_URL}{self.documents}:{method}",
                         json.dumps(body).encode("utf-8"), self.headers, f"Firestore {method}")

    def due(self, now, limit=MAX_TARGETS):
        """nextSendAt <= now olan belgeler, en eskisi önce, sayfa sayfa."""
        found, cursor = [], None
        while len(found) < limit:
            size = min(PAGE_SIZE, limit - len(found))
            query = {
                "from": [{"collectionId": "pushTargets"}],
                "where": {"fieldFilter": {"field": {"fieldPath": "nextSendAt"},
                                          "op": "LESS_THAN_OR_EQUAL",
                                          "value": {"timestampValue": format_time(now)}}},
                "orderBy": [{"field": {"fieldPath": "nextSendAt"}, "direction": "ASCENDING"},
                            {"field": {"fieldPath": "__name__"}, "direction": "ASCENDING"}],
                "limit": size,
            }
            if cursor:
                query["startAt"] = {"values": cursor, "before": False}
            answer = self.call("runQuery", {"structuredQuery": query})
            if not isinstance(answer, list):
                raise SendError("Firestore runQuery: beklenmeyen yanıt")
            page = [row["document"] for row in answer if "document" in row]
            found += page
            if len(page) < size:
                break
            last = page[-1]
            cursor = [last["fields"]["nextSendAt"], {"referenceValue": last["name"]}]
        return found

    def write(self, changes):
        """[(name, updateTime, yeni nextSendAt ya da silmek için None)] yazar.

        Her yazma kendi updateTime önkoşuluyla bağımsızdır. Aynı sırada (başarılı mı, yeni updateTime)
        listesi döndürür; önkoşulu tutmayan kayıt (cihaz araya yazmış) False olur.
        """
        if not changes:
            return []
        with ThreadPoolExecutor(WRITE_WORKERS) as pool:
            outcome = list(pool.map(self.write_one, changes))
        errors = [item for item in outcome if isinstance(item, SendError)]
        if len(errors) == len(outcome):
            raise errors[0]
        # Bir kısmı yazıldıysa yalnız yazılamayanlar atlanır; yazılanların gönderimi sürer.
        self.problems += sorted({f"{error} (kayıtların bir kısmı)" for error in errors})
        return [(False, None) if isinstance(item, SendError) else item for item in outcome]

    def write_one(self, change):
        """Tek kayıt. Toplu batchWrite yerine commit: güvenlik kurallarıyla çalışan yazma budur."""
        name, update_time, moment = change
        write = {"currentDocument": {"updateTime": update_time}}
        if moment is None:
            write["delete"] = name
        else:
            write["update"] = {"name": name, "fields": {
                "nextSendAt": {"timestampValue": format_time(moment)}}}
            write["updateMask"] = {"fieldPaths": ["nextSendAt"]}
        try:
            answer = self.call("commit", {"writes": [write]})
        except SendError as error:
            return self.settle(change, error)
        results = answer.get("writeResults") if isinstance(answer, dict) else None
        if not isinstance(results, list) or len(results) != 1:
            return SendError("Firestore commit: beklenmeyen yanıt")
        return True, (results[0] or {}).get("updateTime")

    def settle(self, change, error):
        """Reddedilen yazma: kayıt değişmiş ya da silinmiş mi, yoksa yanıtı kaybolan ilk deneme mi yazmış?"""
        name, _, moment = change
        status, retried = getattr(error, "status", ""), getattr(error, "retried", False)
        # Kurallar, silinmiş bir kaydı güncellemeyi PERMISSION_DENIED ile reddeder.
        if status not in ("FAILED_PRECONDITION", "NOT_FOUND", "PERMISSION_DENIED"):
            return error
        if status != "PERMISSION_DENIED" and not retried:
            return False, None
        try:
            rows = self.call("batchGet", {"documents": [name]})
            document = rows[0].get("found")
            if document is None:
                return retried and moment is None, None
            if status == "PERMISSION_DENIED":
                return error
            if moment is None:
                return False, None
            same = document["fields"]["nextSendAt"]["timestampValue"]
            return parse_time(same) == parse_time(format_time(moment)), document["updateTime"]
        except (SendError, ValueError, KeyError, TypeError, IndexError, AttributeError):
            return error


# --- APNs ----------------------------------------------------------------------------------

def curl_quote(text):
    if "\n" in text or "\r" in text:
        raise SendError("curl ayarında satır sonu olamaz")
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def curl_config(plans, jwt, topic, now, folder, host=APNS_HOST, http2=True):
    """curl'e stdin'den verilen ayar; token ve JWT komut satırına ya da diske yazılmaz."""
    blocks = []
    for index, plan in enumerate(plans):
        payload = json.dumps(build_payload(plan.day, plan.zone, now), ensure_ascii=False,
                             separators=(",", ":"))
        expiration = int(local_instant(plan.day, WINDOW_END, 0, plan.zone).timestamp())
        headers = [f"authorization: bearer {jwt}", "content-type: application/json",
                   "apns-push-type: liveactivity", f"apns-topic: {topic}", "apns-priority: 10",
                   f"apns-expiration: {expiration}"]
        address = f"{host}/3/device/{plan.token}"
        lines = [f"url = {curl_quote(address)}"]
        lines += [f"header = {curl_quote(header)}" for header in headers]
        lines += [f"data-binary = {curl_quote(payload)}",
                  f"output = {curl_quote(folder + '/' + str(index))}",
                  f'write-out = "{index} %{{http_code}} %{{exitcode}} '
                  '%{time_appconnect} %{size_request} %{size_upload}\\n"',
                  f"connect-timeout = {CONNECT_TIMEOUT}", f"max-time = {TRANSFER_TIMEOUT}"]
        if http2:
            lines.append("http2")
        blocks.append("\n".join(lines))
    return "\nnext\n".join(blocks) + "\n"


def clean_reason(data):
    """APNs yanıtından yalnız bilinen biçimde bir reason adı; başka içerik günlüğe geçmez."""
    try:
        reason = json.loads(data)["reason"]
        if re.fullmatch(r"[A-Za-z]{1,64}", reason):
            return reason
    except (ValueError, KeyError, TypeError):
        pass
    return "Bilinmiyor"


def failure_kind(exit_code, appconnect, sent):
    """Yanıtsız istek hiç çıkmadıysa NOT_SENT, çıkmış olabilirse NO_ANSWER.

    Zaman aşımında (28) TLS bitmemiş ve hiç bayt gönderilmemiş olmalı. time_appconnect tek başına yetmez:
    paylaşılan HTTP/2 bağlantısında istek gitse de 0 olabilir.
    """
    if exit_code in CURL_NOT_CONNECTED:
        return NOT_SENT
    if exit_code == CURL_TIMED_OUT and appconnect == 0 and sent == 0:
        return NOT_SENT
    return NO_ANSWER


def push(plans, jwt, topic, now, host=APNS_HOST, http2=True):
    """Her plan için (HTTP kodu, reason), yanıt yoksa NOT_SENT ya da NO_ANSWER döndürür.

    SendError yalnız hiçbir istek çıkmadıysa atılır.
    """
    with tempfile.TemporaryDirectory(prefix="lida-") as folder:  # 0700; yalnız yanıt gövdeleri
        config = curl_config(plans, jwt, topic, now, folder.replace("\\", "/"), host, http2)
        command = ["curl", "-q", "--silent", "--parallel", "--parallel-max", "50", "--config", "-"]
        try:
            done = subprocess.run(command, input=config.encode("utf-8"), capture_output=True,
                                  timeout=CURL_TIMEOUT)
            output = done.stdout
            if done.returncode in (2, 4) and not output:  # ayar okunamadı ya da özellik yok
                raise SendError("curl ayarı kabul etmedi")
        except subprocess.TimeoutExpired as error:
            output = error.stdout or b""
        except OSError:
            raise SendError("curl çalıştırılamadı") from None
        results = [NO_ANSWER] * len(plans)
        for match in RESULT_RE.finditer(output.decode("ascii", "replace")):
            index, status = int(match[1]), int(match[2])
            if index >= len(plans):
                continue
            if status == 0:
                results[index] = failure_kind(int(match[3]), float(match[4]),
                                              int(match[5]) + int(match[6]))
                continue
            reason = ""
            if status != 200:
                try:
                    with open(os.path.join(folder, str(index)), "rb") as file:
                        reason = clean_reason(file.read(4096))
                except OSError:
                    reason = "Bilinmiyor"
            results[index] = (status, reason)
        return results


# --- Çalışma -------------------------------------------------------------------------------

def run_send(db, push_batch, clock, zones=load_zone, monotonic=time.monotonic):
    """Zamanı gelenleri işler; (sayılar, reason toplamları, hata metinleri) döndürür.

    push_batch(planlar, şimdi) -> [(kod, reason)]
    """
    counts, reasons, errors = Counter(), Counter(), []
    gone, invalid = [], []   # 410 ve 400 alan kayıtlar; silme kararı çalışmanın sonunda
    attempts = 0
    started = monotonic()
    documents = db.due(clock())
    counts["okunan"] = len(documents)

    def write(changes, label):
        """Gönderim sonrası yazma: hata diğer kayıtları düşürmez, iş sonunda hata verir."""
        if not changes:
            return
        try:
            done = sum(ok for ok, _ in db.write(changes))
        except SendError as error:
            errors.append(f"{label}: yazılamadı ({error})")
            return
        counts[label] += done
        counts["değişmiş, atlanan"] += len(changes) - done

    for start in range(0, len(documents), BATCH_SIZE):
        if monotonic() - started > TIME_BUDGET:
            counts["süre yetmedi, kalan"] = len(documents) - start
            break
        now = clock()
        plans = [plan_for(document, now, zones)
                 for document in documents[start:start + BATCH_SIZE]]
        counts["bozuk, yazılamayan"] += plans.count(None)
        plans = [plan for plan in plans if plan]
        if not plans:
            continue

        # Önce yaz, sonra gönder: aynı anda iki çalışma olsa da kayıt bir kez gönderilir.
        try:
            written = db.write([(plan.name, plan.update_time, plan.next_send) for plan in plans])
        except SendError as error:
            errors.append(str(error))
            break
        claimed = []
        for plan, (ok, update_time) in zip(plans, written):
            if not ok:
                counts["değişmiş, atlanan"] += 1
            elif plan.action == "send":
                plan.update_time = update_time
                claimed.append(plan)
            else:
                counts[{"expired": "süresi dolmuş, silinen", "shift": "kaydırılan",
                        "unsupported": "production olmayan, silinen",
                        "corrupt": "bozuk, ertelenen"}[plan.action]] += 1
        if not claimed:
            continue

        problem = None
        try:
            results = push_batch(claimed, now)
        except SendError as error:
            problem = str(error)
            results = [NOT_SENT] * len(claimed)
        attempts += len(claimed)
        retry = []
        for plan, result in zip(claimed, results):
            status, reason = result
            if status == 200:
                counts["gönderilen"] += 1
                continue
            if result == NO_ANSWER:
                counts["yanıtsız, gönderilmiş sayılan"] += 1
                continue
            reasons[f"{status} {reason}"] += 1
            if status == 410:
                gone.append(plan)
            elif status == 400 and reason in INVALID_REASONS:
                invalid.append(plan)
            elif status in (0, 429) or status >= 500:
                retry.append(plan)
            else:
                problem = "APNs isteği reddetti, gönderim durduruldu"
                if reason in AUTH_REASONS:
                    retry.append(plan)
        write([(plan.name, plan.update_time, clock() + RETRY_DELAY)
               for plan in retry if plan.update_time], "yeniden denenecek")
        if not problem and not any(status for status, _ in results):
            problem = "APNs'ten hiç yanıt alınamadı"
        if problem:
            errors.append(problem)
            break

    if invalid and not counts["gönderilen"]:
        counts["geçersiz, silinmeyen"] = len(invalid)
        if attempts >= ALL_INVALID_MINIMUM and len(invalid) == attempts:
            errors.append("gönderimlerin tamamı token/topic hatası verdi; kayıtlar silinmedi "
                          "(APNS_TOPIC ve anahtarı denetle)")
        invalid = []
    write([(plan.name, plan.update_time, None) for plan in gone + invalid if plan.update_time],
          "geçersiz, silinen")
    return counts, reasons, errors


def run_cleanup(db, now, zones=load_zone):
    """Gönderim kapalıyken de süresi dolan kayıtları siler; gönderim yapmaz, başka kayda dokunmaz.

    Süresi dolan kaydın `nextSendAt`'i de geçmiştir, bu yüzden `due` hepsini bulur.
    """
    documents = db.due(now)
    counts = Counter({"okunan": len(documents)})
    plans = [plan_for(document, now, zones) for document in documents]
    stale = [plan for plan in plans if plan and plan.action in ("expired", "unsupported")]
    done = sum(ok for ok, _ in db.write([(plan.name, plan.update_time, None) for plan in stale]))
    counts["süresi dolmuş, silinen"] = done
    counts["değişmiş, atlanan"] = len(stale) - done
    return counts


def run_dry(db, now, zones=load_zone):
    labels = {"send": "gönderilecek", "shift": "kaydırılacak",
              "expired": "süresi dolmuş, silinecek",
              "unsupported": "production olmayan, silinecek",
              "corrupt": "bozuk, ertelenecek"}
    documents = db.due(now)
    counts = Counter({"okunan": len(documents)})
    for document in documents:
        plan = plan_for(document, now, zones)
        counts[labels[plan.action] if plan else "bozuk, yazılamayan"] += 1
    return counts


def require_http2():
    try:
        output = subprocess.run(["curl", "-q", "--version"], capture_output=True, timeout=30).stdout
    except (OSError, subprocess.TimeoutExpired):
        raise SendError("curl çalıştırılamadı") from None
    if b"HTTP2" not in output.split():
        raise SendError("curl HTTP/2 desteklemiyor")


def require_legacy_zones():
    try:
        for name in LEGACY_ZONES:
            load_zone(name)
    except Exception:
        raise SendError("eski saat dilimi adları yok (tzdata-legacy paketi gerekli)") from None


def connect():
    return Firestore(env_value("FIREBASE_PROJECT_ID"), firebase_id_token())


def require_backups_closed():
    """Kurallar yedekleri bu kimliğe kapatmalı; okunabiliyorsa yetki ayrımı bozulmuştur."""
    try:
        connect().call("runQuery", {"structuredQuery": {"from": [{"collectionId": "users"}], "limit": 1}})
    except HttpError as error:
        if error.status == "PERMISSION_DENIED":
            return
        raise
    raise SendError("gönderici users koleksiyonunu okuyabiliyor (kuralları denetle)")


def run_check():
    """Bütün denetimleri yapar, ilk hatada durmaz."""
    steps = [
        ("curl HTTP/2", require_http2),
        ("eski saat dilimi adları", require_legacy_zones),
        ("APNs anahtarı imzalıyor", apns_settings),
        ("Firebase girişi ve Firestore sorgusu",
         lambda: connect().due(datetime.now(UTC), limit=1)),
        ("kullanıcı yedekleri göndericiye kapalı", require_backups_closed),
    ]
    failed = False
    for label, action in steps:
        try:
            action()
            print(f"tamam: {label}")
        except SendError as error:
            failed = True
            print(f"HATA: {label}: {error}")
    return 1 if failed else 0


def rough(number):
    """Günlük herkese açık: kullanıcı sayısı anlaşılmasın diye yalnız aralık."""
    for limit, label in ((1, "0"), (10, "1–9"), (100, "10–99"), (1000, "100–999")):
        if number < limit:
            return label
    return "1000+"


def print_counts(title, counts):
    print(title)
    for label, number in counts.items():
        if number or label == "okunan":
            print(f"  {label}: {rough(number)}")


def main(arguments=None):
    parser = argparse.ArgumentParser(description="LIDA Günün sorusu göndericisi")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--send", action="store_true", help="gönder")
    mode.add_argument("--cleanup", action="store_true", help="yalnız süresi dolan kayıtları sil")
    mode.add_argument("--dry-run", action="store_true", help="oku ve say; yazma, gönderme")
    mode.add_argument("--check", action="store_true", help="kimlik bilgilerini dene")
    options = parser.parse_args(arguments)
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    try:
        if options.check:
            return run_check()
        if options.dry_run:
            print_counts("Deneme (yazma ve gönderme yok):", run_dry(connect(), datetime.now(UTC)))
            return 0
        if options.cleanup:
            db = connect()
            print_counts("Temizlik:", run_cleanup(db, datetime.now(UTC)))
            for error in db.problems:
                print(f"HATA: {error}")
            return 1 if db.problems else 0
        require_http2()
        jwt, topic = apns_settings()
        db = connect()
        counts, reasons, errors = run_send(
            db, lambda plans, now: push(plans, jwt, topic, now),
            lambda: datetime.now(UTC))
        print_counts("Sonuç:", counts)
        if reasons:
            print_counts("APNs hataları:", reasons)
        errors += db.problems
        for error in errors:
            print(f"HATA: {error}")
        return 1 if errors else 0
    except SendError as error:
        print(f"HATA: {error}")
    except Exception as error:  # iz dökümü gizli değer taşıyabilir: yalnız türü
        print(f"HATA: beklenmeyen {type(error).__name__}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
