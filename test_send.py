"""send.py testleri. İnternete çıkmaz, gizli değer istemez; saat dilimleri de testin içindedir."""
import contextlib
import io
import json
import os
import shutil
import socket
import struct
import subprocess
import threading
import unittest
from datetime import date, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock
from zoneinfo import ZoneInfo

import send
from send import UTC

TOKEN = "ab" * 32


def make_zone(rule):
    """POSIX kuralından ZoneInfo üretir; böylece tzdata'sız Windows'ta da çalışır."""
    def block(version):
        header = b"TZif" + version + b"\0" * 15 + struct.pack(">6I", 0, 0, 0, 0, 1, 4)
        return header + struct.pack(">iBB", 0, 0, 0) + b"UTC\0"
    data = block(b"2") + block(b"2") + b"\n" + rule.encode("ascii") + b"\n"
    return ZoneInfo.from_file(io.BytesIO(data))


ZONES = {
    "Europe/Istanbul": make_zone("<+03>-3"),
    "Europe/Berlin": make_zone("CET-1CEST,M3.5.0,M10.5.0/3"),
}


def load_zone(name):
    return ZONES[name]


def utc(*parts):
    return datetime(*parts, tzinfo=UTC)


NOW = utc(2026, 12, 17, 12, 0)  # İstanbul 15:00


class FakeFirestore:
    """runQuery ve commit'i önkoşullarıyla taklit eder; Firestore sınıfının post'u yerine geçer."""

    def __init__(self):
        self.docs, self.version = {}, 0
        self.queries, self.fail = 0, {}

    def stamp(self):
        self.version += 1
        return f"2026-12-17T00:00:00.{self.version:06d}Z"

    def add(self, uid, **changes):
        fields = {
            "token": {"stringValue": TOKEN}, "env": {"stringValue": "production"},
            "tz": {"stringValue": "Europe/Istanbul"},
            "nextSendAt": {"timestampValue": send.format_time(NOW - timedelta(minutes=5))},
            "activeUntil": {"timestampValue": send.format_time(NOW + timedelta(days=20))},
        }
        for key, value in changes.items():
            if value is None:
                del fields[key]
            elif isinstance(value, datetime):
                fields[key] = {"timestampValue": send.format_time(value)}
            else:
                fields[key] = {"stringValue": value}
        name = f"projects/p/databases/(default)/documents/pushTargets/{uid}"
        self.docs[name] = {"name": name, "fields": fields, "updateTime": self.stamp()}
        return name

    def next_send(self, name):
        return send.parse_time(self.docs[name]["fields"]["nextSendAt"]["timestampValue"])

    def post(self, url, body, headers, label):
        body, method = json.loads(body), url.rsplit(":", 1)[1]
        if self.fail.get(method):
            self.fail[method] -= 1
            raise send.SendError(f"{label}: HTTP 503")
        return getattr(self, method)(body)

    def runQuery(self, body):
        self.queries += 1
        query = body["structuredQuery"]
        limit = send.parse_time(query["where"]["fieldFilter"]["value"]["timestampValue"])
        rows = sorted((self.next_send(name), name) for name in self.docs)
        rows = [row for row in rows if row[0] <= limit]
        if "startAt" in query:
            moment, reference = query["startAt"]["values"]
            after = (send.parse_time(moment["timestampValue"]), reference["referenceValue"])
            rows = [row for row in rows if row > after]
        rows = rows[:query["limit"]]
        return [{"document": json.loads(json.dumps(self.docs[name]))} for _, name in rows] \
            or [{"readTime": "2026-12-17T12:00:00Z"}]

    def batchGet(self, body):
        (name,) = body["documents"]
        return [{"found": self.docs[name]} if name in self.docs else {"missing": name}]

    def commit(self, body):
        (write,) = body["writes"]
        name = write.get("delete") or write["update"]["name"]
        doc = self.docs.get(name)
        if not doc:
            raise send.HttpError("Firestore commit: HTTP 404", "NOT_FOUND")
        if doc["updateTime"] != write["currentDocument"]["updateTime"]:
            raise send.HttpError("Firestore commit: HTTP 400", "FAILED_PRECONDITION")
        if "delete" in write:
            del self.docs[name]
            return {"writeResults": [{}]}
        assert write["updateMask"] == {"fieldPaths": ["nextSendAt"]}
        doc["fields"].update(write["update"]["fields"])
        doc["updateTime"] = self.stamp()
        return {"writeResults": [{"updateTime": doc["updateTime"]}]}


class SlotTests(unittest.TestCase):
    def test_shared_vectors(self):
        self.assertEqual(send.slot_minute("testuid", date(2026, 12, 17)), 1028)
        self.assertEqual(send.slot_minute("abc123", date(2027, 1, 1)), 768)

    def test_range(self):
        minutes = [send.slot_minute(f"u{i}", date(2026, 12, 17)) for i in range(2000)]
        self.assertGreaterEqual(min(minutes), 600)
        self.assertLessEqual(max(minutes), 1259)

    def test_daylight_saving(self):
        berlin = ZONES["Europe/Berlin"]
        # Aynı yerel saat, geçişten önce UTC+1, sonra UTC+2; sonbaharda tersi.
        self.assertEqual(send.local_instant(date(2027, 3, 27), 12, 0, berlin), utc(2027, 3, 27, 11))
        self.assertEqual(send.local_instant(date(2027, 3, 28), 12, 0, berlin), utc(2027, 3, 28, 10))
        self.assertEqual(send.local_instant(date(2027, 10, 30), 12, 0, berlin), utc(2027, 10, 30, 10))
        self.assertEqual(send.local_instant(date(2027, 10, 31), 12, 0, berlin), utc(2027, 10, 31, 11))

    def test_claim_crosses_daylight_saving(self):
        fake = FakeFirestore()
        now = utc(2027, 3, 27, 13)
        name = fake.add("u", tz="Europe/Berlin", nextSendAt=now, activeUntil=now + timedelta(days=9))
        plan = send.plan_for(fake.docs[name], now, load_zone)
        local = plan.next_send.astimezone(ZONES["Europe/Berlin"])
        self.assertEqual(local.date(), date(2027, 3, 28))
        self.assertEqual(local.hour * 60 + local.minute, send.slot_minute("u", date(2027, 3, 28)))

    def test_timestamps(self):
        self.assertEqual(send.parse_time("2026-12-17T12:00:00Z"), NOW)
        self.assertEqual(send.parse_time("2026-12-17T12:00:00.123456789Z").microsecond, 123456)
        self.assertEqual(send.parse_time("2026-12-17T12:00:00.5Z").microsecond, 500000)
        self.assertEqual(send.parse_time(send.format_time(NOW)), NOW)


class PlanTests(unittest.TestCase):
    def plan(self, now, uid="testuid", **changes):
        fake = FakeFirestore()
        name = fake.add(uid, **changes)
        return send.plan_for(fake.docs[name], now, load_zone)

    def test_send_moves_to_tomorrow(self):
        plan = self.plan(NOW)
        self.assertEqual((plan.action, plan.day), ("send", date(2026, 12, 17)))
        self.assertEqual(plan.next_send,
                         send.slot_time("testuid", date(2026, 12, 18), ZONES["Europe/Istanbul"]))

    def test_window_edges(self):
        for hour, minute, action in ((6, 59, "shift"), (7, 0, "send"), (18, 59, "send"), (19, 0, "shift")):
            now = utc(2026, 12, 17, hour, minute)  # İstanbul = UTC+3
            self.assertEqual(self.plan(now, nextSendAt=now).action, action, (hour, minute))

    def test_too_early_shifts_to_today(self):
        now = utc(2026, 12, 17, 5)
        self.assertEqual(self.plan(now, nextSendAt=now).next_send, utc(2026, 12, 17, 14, 8))  # 17:08

    def test_too_late_shifts_to_tomorrow(self):
        now = utc(2026, 12, 17, 19, 30)
        plan = self.plan(now, nextSendAt=now)
        self.assertEqual(plan.next_send.astimezone(ZONES["Europe/Istanbul"]).date(), date(2026, 12, 18))

    def test_yesterdays_plan_is_not_sent(self):
        old = NOW - timedelta(days=1)
        plan = self.plan(NOW, nextSendAt=old)  # bugünkü saat 17:08 daha gelmedi
        self.assertEqual((plan.action, plan.next_send), ("shift", utc(2026, 12, 17, 14, 8)))
        plan = self.plan(utc(2026, 12, 17, 15), nextSendAt=old)  # 18:00: bugünkü de geçti
        self.assertEqual(plan.action, "shift")
        self.assertEqual(plan.next_send.astimezone(ZONES["Europe/Istanbul"]).date(), date(2026, 12, 18))

    def test_expired_wins_over_corrupt(self):
        plan = self.plan(NOW, activeUntil=NOW - timedelta(seconds=1), tz="Yok/Boyle")
        self.assertEqual(plan.action, "expired")

    def test_corrupt_documents(self):
        cases = [{"tz": "Yok/Boyle"}, {"tz": None}, {"token": "XYZ"}, {"token": TOKEN + "\n"},
                 {"token": "a" * 63}, {"token": "a" * 401}, {"env": None}, {"activeUntil": None}, {"activeUntil": "metin"}]
        for changes in cases:
            plan = self.plan(NOW, **changes)
            self.assertEqual((plan.action, plan.next_send), ("corrupt", NOW + send.CORRUPT_DELAY), changes)
        for document in (None, {}, {"name": "x"}, {"name": 1, "updateTime": 2}):
            self.assertIsNone(send.plan_for(document, NOW, load_zone))
        self.assertEqual(send.plan_for({"name": "a/b", "updateTime": "t"}, NOW).action, "corrupt")

    def test_long_tokens(self):
        for length in (64, 256, 400):
            self.assertEqual(self.plan(NOW, token="a" * length).action, "send", length)

    def test_other_environments_are_removed(self):
        for env in ("sandbox", "baska"):
            plan = self.plan(NOW, env=env)
            self.assertEqual((plan.action, plan.next_send), ("unsupported", None))

    def test_fixed_offset_zones(self):
        for name, minutes in (("GMT+0300", 180), ("GMT-0330", -210), ("GMT+3", 180),
                              ("UTC+05:30", 330), ("GMT+0000", 0)):
            self.assertEqual(send.load_zone(name).utcoffset(NOW), timedelta(minutes=minutes), name)
        doc = FakeFirestore()
        doc = doc.docs[doc.add("testuid", tz="GMT+0300")]
        plan = send.plan_for(doc, NOW)
        self.assertEqual((plan.action, plan.day), ("send", date(2026, 12, 17)))
        for name in ("GMT+9900", "GMT+03000", "GMT+"):
            with self.assertRaises(Exception):
                send.load_zone(name)

    def test_real_loader_rejects_bad_zones(self):
        for name in ("../../etc/passwd", "/etc/passwd", "Yok/Boyle", "", "Europe", "a\0b", "GMT+9900"):
            fake = FakeFirestore()
            doc = fake.docs[fake.add("u", tz=name)]
            self.assertEqual(send.plan_for(doc, NOW).action, "corrupt", name)


class PayloadTests(unittest.TestCase):
    def test_payload(self):
        aps = send.build_payload(date(2026, 12, 17), ZONES["Europe/Istanbul"], NOW)["aps"]
        self.assertEqual(aps, {
            "timestamp": int(NOW.timestamp()),
            "event": "start",
            "attributes-type": "QuizActivityAttributes",
            "attributes": {"day": "2026-12-17", "sticker": "❓"},
            "content-state": {"wordID": "", "prompt": "", "options": [], "correctIndex": 0},
            "stale-date": int(utc(2026, 12, 17, 21).timestamp()),
            "alert": {"title": {"loc-key": "Günün sorusu"},
                      "body": {"loc-key": "Bugünkü kelimenin anlamını biliyor musun?"},
                      "sound": "default"},
        })

    def test_curl_config(self):
        plans = [send.Plan("send", "n", "t", None, token, date(2026, 12, 17),
                           ZONES["Europe/Istanbul"]) for token in (TOKEN, "cd" * 32)]
        config = send.curl_config(plans, "J.W.T", "x.push-type.liveactivity", NOW, "/tmp/x")
        first, second = config.split("\nnext\n")
        self.assertIn(f'url = "https://api.push.apple.com/3/device/{TOKEN}"', first)
        self.assertIn(f'url = "https://api.push.apple.com/3/device/{"cd" * 32}"', second)
        for line in ('header = "authorization: bearer J.W.T"', 'header = "apns-push-type: liveactivity"',
                     'header = "apns-topic: x.push-type.liveactivity"', 'header = "apns-priority: 10"',
                     f'header = "apns-expiration: {int(utc(2026, 12, 17, 19).timestamp())}"', "http2"):
            self.assertIn(line, first.split("\n"))
            self.assertIn(line, second.strip().split("\n"))

    def test_reason_is_sanitized(self):
        self.assertEqual(send.clean_reason(b'{"reason":"BadDeviceToken"}'), "BadDeviceToken")
        for body in (b"", b"[]", b'{"reason":5}', b'{"reason":"a b"}', b"\xff", b'{"reason":"' + b"a" * 65 + b'"}'):
            self.assertEqual(send.clean_reason(body), "Bilinmiyor")


class SignatureTests(unittest.TestCase):
    def test_der_to_raw(self):
        # Başında sıfır dolgusu olan r ve 32 bayttan kısa s.
        der = bytes([0x30, 39, 2, 33, 0]) + b"\x80" + b"\x11" * 31 + bytes([2, 2, 0x01, 0x02])
        raw = send.der_to_raw(der)
        self.assertEqual(raw, b"\x80" + b"\x11" * 31 + b"\0" * 30 + b"\x01\x02")

    def test_bad_der(self):
        for der in (b"", b"\x30\x00", b"\x31" + b"\0" * 10, bytes([0x30, 6, 2, 9, 1, 2, 1, 1]),
                    bytes([0x30, 8, 2, 1, 1, 2, 1, 1, 0, 0])):
            with self.assertRaises(send.SendError):
                send.der_to_raw(der)

    @unittest.skipUnless(shutil.which("openssl"), "openssl yok")
    def test_jwts_with_throwaway_keys(self):
        def key(*options):
            return subprocess.run(["openssl", "genpkey", *options], capture_output=True,
                                  check=True).stdout.decode("ascii")
        ec = key("-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:P-256")
        body_only = "".join(line for line in ec.splitlines() if "-----" not in line)
        for pem in (ec, body_only, ec.replace("\n", "\\n")):
            values = {"APNS_P8": pem, "APNS_KEY_ID": "ABCDE12345", "APPLE_TEAM_ID": "ABCDE12345",
                      "APNS_TOPIC": "com.example.app\n"}
            with mock.patch.dict(os.environ, values):
                jwt, topic = send.apns_settings()
            self.assertEqual(topic, "com.example.app.push-type.liveactivity")
            self.assertEqual(len(jwt.split(".")[2]), 86)  # 64 bayt, dolgusuz base64url
        rsa = key("-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048")
        jwt = send.make_jwt({"alg": "RS256"}, {}, rsa, "x")
        self.assertEqual(len(jwt.split(".")[2]), 342)  # 256 bayt
        with self.assertRaises(send.SendError):
            send.make_jwt({}, {}, send.normalize_pem("bozuk"), "x")


class RunTests(unittest.TestCase):
    def setUp(self):
        self.fake = FakeFirestore()
        self.db = send.Firestore("p", "t", post=self.fake.post)
        self.pushed = []

    def run_send(self, answer=(200, ""), **options):
        """answer: tek yanıt ya da uid -> yanıt işlevi."""
        def push_batch(plans, now):
            uids = [plan.name.rsplit("/", 1)[1] for plan in plans]
            self.pushed += uids
            return [answer(uid) if callable(answer) else answer for uid in uids]
        return send.run_send(self.db, push_batch, lambda: NOW, load_zone, **options)

    def test_success_claims_before_sending(self):
        name = self.fake.add("testuid")
        seen = []
        def push_batch(plans, now):
            seen.append(self.fake.next_send(name))
            return [(200, "")]
        counts, reasons, errors = send.run_send(self.db, push_batch, lambda: NOW, load_zone)
        tomorrow = send.slot_time("testuid", date(2026, 12, 18), ZONES["Europe/Istanbul"])
        self.assertEqual(seen, [tomorrow])
        self.assertEqual((counts["gönderilen"], dict(reasons), errors), (1, {}, []))
        self.run_send()
        self.assertEqual(self.pushed, [])  # ikinci çalışma aynı gün göndermez

    def test_cleanup_deletes_only_expired(self):
        fresh = self.fake.add("fresh")
        old = self.fake.add("old", activeUntil=NOW - timedelta(minutes=1))
        before = self.fake.next_send(fresh)
        counts = send.run_cleanup(self.db, NOW, load_zone)
        self.assertEqual((counts["süresi dolmuş, silinen"], old in self.fake.docs), (1, False))
        self.assertEqual(self.fake.next_send(fresh), before)

    def test_paging_and_limit(self):
        for index in range(650):
            self.fake.add(f"u{index:04d}")
        self.assertEqual(len({doc["name"] for doc in self.db.due(NOW)}), 650)
        self.assertEqual(self.fake.queries, 3)
        self.assertEqual(len(self.db.due(NOW, limit=400)), 400)
        counts, _, _ = self.run_send()
        self.assertEqual((counts["gönderilen"], len(set(self.pushed))), (650, 650))

    def test_precondition_skips_changed_document(self):
        self.fake.add("a")
        changed = self.fake.add("b")
        documents = self.db.due(NOW)
        self.fake.docs[changed]["updateTime"] = self.fake.stamp()  # cihaz araya yazdı
        with mock.patch.object(self.db, "due", return_value=documents):
            counts, _, errors = self.run_send()
        self.assertEqual((self.pushed, counts["değişmiş, atlanan"], errors), (["a"], 1, []))

    def test_temporary_errors_are_restored(self):
        for answer in ((429, "TooManyRequests"), (500, "InternalServerError"), (503, "Shutdown"),
                       (0, "Baglanti")):
            self.fake.docs.clear()
            failing, fine = self.fake.add("a"), self.fake.add("b")
            counts, reasons, errors = self.run_send(lambda uid: answer if uid == "a" else (200, ""))
            self.assertEqual(self.fake.next_send(failing), NOW + send.RETRY_DELAY)
            self.assertGreater(self.fake.next_send(fine), NOW + timedelta(hours=12))
            self.assertEqual((counts["yeniden denenecek"], errors), (1, []))
            self.assertEqual(reasons, {f"{answer[0]} {answer[1]}": 1})

    def test_restore_respects_precondition(self):
        name = self.fake.add("a")
        def push_batch(plans, now):
            self.fake.docs[name]["updateTime"] = self.fake.stamp()  # cihaz gönderim sırasında yazdı
            return [(503, "Shutdown")]
        counts, _, _ = send.run_send(self.db, push_batch, lambda: NOW, load_zone)
        self.assertGreater(self.fake.next_send(name), NOW + send.RETRY_DELAY)
        self.assertEqual(counts["değişmiş, atlanan"], 1)

    def test_no_connection_and_missing_curl(self):
        name = self.fake.add("a")
        self.assertTrue(self.run_send((0, "Baglanti"))[2])
        self.assertEqual(self.fake.next_send(name), NOW + send.RETRY_DELAY)
        self.fake.docs.clear()
        name = self.fake.add("a")
        def push_batch(plans, now):
            raise send.SendError("curl çalıştırılamadı")
        self.assertIn("curl çalıştırılamadı", send.run_send(self.db, push_batch, lambda: NOW, load_zone)[2])
        self.assertEqual(self.fake.next_send(name), NOW + send.RETRY_DELAY)

    def test_invalid_tokens_are_deleted(self):
        answers = {"a": (400, "BadDeviceToken"), "b": (400, "DeviceTokenNotForTopic"),
                   "c": (410, "Unregistered"), "d": (410, "ExpiredToken")}
        for uid in "abcdefgh":
            self.fake.add(uid)
        counts, _, errors = self.run_send(lambda uid: answers.get(uid, (200, "")))
        self.assertEqual((counts["geçersiz, silinen"], len(self.fake.docs), errors), (4, 4, []))

    def test_delete_respects_precondition(self):
        name = self.fake.add("a")
        def push_batch(plans, now):
            self.fake.docs[name]["updateTime"] = self.fake.stamp()  # yeni token yazıldı
            return [(410, "Unregistered")]
        send.run_send(self.db, push_batch, lambda: NOW, load_zone)
        self.assertIn(name, self.fake.docs)

    def test_invalid_tokens_stay_without_any_success(self):
        answers = {"a": (410, "Unregistered"), "b": (400, "DeviceTokenNotForTopic")}
        for uid in "abcdef":
            self.fake.add(uid)
        counts, _, errors = self.run_send(lambda uid: answers.get(uid, (400, "BadDeviceToken")))
        # 410 her zaman silinir; tamamı geçersiz olmadığı için iş hata vermez.
        self.assertEqual((len(self.fake.docs), counts["geçersiz, silinmeyen"],
                          counts["geçersiz, silinen"], errors), (5, 5, 1, []))

    def test_all_invalid_fails_from_five(self):
        for count, failed in ((4, False), (5, True), (250, True)):
            self.fake.docs.clear()
            self.pushed.clear()
            for index in range(count):
                self.fake.add(f"u{index:03d}")
            errors = self.run_send((400, "BadDeviceToken"))[2]
            self.assertEqual((bool(errors), len(self.pushed), len(self.fake.docs)), (failed, count, count))
            self.assertEqual(self.db.due(NOW), [])  # yarına alındı

    def test_fake_records_do_not_block_real_ones(self):
        for index in range(100):
            self.fake.add(f"sahte{index:03d}", nextSendAt=NOW - timedelta(minutes=9))
        for index in range(50):
            self.fake.add(f"gercek{index:03d}")
        counts, _, errors = self.run_send(
            lambda uid: (400, "BadDeviceToken") if uid.startswith("sahte") else (200, ""))
        self.assertEqual((counts["gönderilen"], counts["geçersiz, silinen"], errors), (50, 100, []))
        self.assertEqual(len(self.fake.docs), 50)
        self.assertTrue(all("/gercek" in name for name in self.fake.docs))

    def test_other_4xx_stops_without_deleting(self):
        for index in range(150):
            self.fake.add(f"u{index:03d}")
        counts, _, errors = self.run_send((403, "BadEnvironmentKeyInToken"))
        self.assertEqual((len(self.fake.docs), len(self.pushed), len(errors)), (150, 100, 1))
        self.assertEqual(counts["yeniden denenecek"], 0)

    def test_unanswered_request_is_not_repeated(self):
        name = self.fake.add("a")
        self.fake.add("b")
        counts, _, errors = self.run_send(lambda uid: send.NO_ANSWER if uid == "a" else (200, ""))
        self.assertGreater(self.fake.next_send(name), NOW + timedelta(hours=12))
        self.assertEqual((counts["yanıtsız, gönderilmiş sayılan"], errors), (1, []))

    def test_bad_provider_key_is_restored(self):
        name = self.fake.add("a")
        self.assertTrue(self.run_send((403, "InvalidProviderToken"))[2])
        self.assertEqual(self.fake.next_send(name), NOW + send.RETRY_DELAY)

    def test_mixed_documents(self):
        corrupt = self.fake.add("bozuk", tz="Yok/Boyle")
        expired = self.fake.add("eski", activeUntil=NOW - timedelta(days=1))
        shifted = self.fake.add("gec", nextSendAt=NOW - timedelta(days=2))
        sandbox = self.fake.add("deneme", env="sandbox")
        self.fake.add("iyi")
        counts, _, errors = self.run_send()
        self.assertEqual((self.pushed, errors), (["iyi"], []))
        self.assertNotIn(expired, self.fake.docs)
        self.assertNotIn(sandbox, self.fake.docs)
        self.assertEqual(self.fake.next_send(corrupt), NOW + send.CORRUPT_DELAY)
        self.assertGreater(self.fake.next_send(shifted), NOW)
        self.assertEqual((counts["bozuk, ertelenen"], counts["kaydırılan"]), (1, 1))

    def test_failed_claim_sends_nothing(self):
        self.fake.add("a")
        self.fake.fail["commit"] = 1
        self.assertEqual(self.run_send()[2], ["Firestore commit: HTTP 503"])
        self.assertEqual(self.pushed, [])

    def test_partly_failed_write(self):
        names = [self.fake.add(uid) for uid in ("a", "b", "c")]
        changes = [(name, self.fake.docs[name]["updateTime"], NOW) for name in names]
        changes[1] = (names[1], "eski", NOW)
        self.assertEqual([ok for ok, _ in self.db.write(changes)], [True, False, True])
        self.fake.fail["commit"] = 1
        changes = [(name, self.fake.docs[name]["updateTime"], None) for name in names]
        self.assertEqual(sorted(ok for ok, _ in self.db.write(changes)), [False, True, True])
        self.assertEqual(self.db.write([]), [])
        self.assertEqual(self.db.problems, ["Firestore commit: HTTP 503 (kayıtların bir kısmı)"])

    def test_lost_answer_counts_as_written(self):
        """İlk deneme yazıldı, yanıtı kayboldu; ikincisi önkoşula takıldı."""
        name = self.fake.add("a")
        moment = NOW + timedelta(days=1)
        stale = (name, self.fake.docs[name]["updateTime"], moment)
        self.assertEqual(self.db.write([stale])[0][0], True)
        error = send.HttpError("x", "FAILED_PRECONDITION", retried=True)
        self.assertEqual(self.db.settle(stale, error), (True, self.fake.docs[name]["updateTime"]))
        self.assertFalse(self.db.settle((name, "x", NOW), error)[0])
        self.assertFalse(self.db.settle(stale, send.HttpError("x", "FAILED_PRECONDITION"))[0])

    def test_denied_write(self):
        name = self.fake.add("a")
        error = send.HttpError("x", "PERMISSION_DENIED")
        self.assertIs(self.db.settle((name, "x", NOW), error), error)
        del self.fake.docs[name]
        self.assertEqual(self.db.settle((name, "x", NOW), error), (False, None))

    def test_time_budget(self):
        self.fake.add("a")
        ticks = iter([0, send.TIME_BUDGET + 1])
        counts, _, _ = self.run_send(monotonic=lambda: next(ticks))
        self.assertEqual((self.pushed, counts["süre yetmedi, kalan"]), ([], 1))

    def test_dry_run_changes_nothing(self):
        self.fake.add("a")
        self.fake.add("b", tz="Yok/Boyle")
        before = json.dumps(self.fake.docs)
        counts = send.run_dry(self.db, NOW, load_zone)
        self.assertEqual(counts, {"okunan": 2, "gönderilecek": 1, "bozuk, ertelenecek": 1})
        self.assertEqual(json.dumps(self.fake.docs), before)


class FirebaseLoginTests(unittest.TestCase):
    ENV = {"GCP_SA_JSON": json.dumps({"client_email": "e@x", "private_key": "k"}),
           "APNS_TOPIC": "com.x.eng", "FIREBASE_API_KEY": "a&b", "FIREBASE_PROJECT_ID": "p"}

    def test_signs_in_as_sender(self):
        with mock.patch.dict(os.environ, self.ENV), \
                mock.patch.object(send, "normalize_pem", side_effect=lambda key: key), \
                mock.patch.object(send, "make_jwt", return_value="jwt") as jwt, \
                mock.patch.object(send, "http_post", return_value={"idToken": "id"}) as post:
            self.assertEqual(send.firebase_id_token(), "id")
        claims = jwt.call_args.args[1]
        self.assertEqual((claims["uid"], claims["iss"], claims["sub"]), (send.SENDER_UID, "e@x", "e@x"))
        self.assertTrue(post.call_args.args[0].endswith("?key=a%26b"))
        self.assertEqual(post.call_args.args[2]["X-Ios-Bundle-Identifier"], "com.x.eng")

    def test_error_status_hides_details(self):
        self.assertEqual(send.error_status(b'{"error": {"status": "NOT_FOUND", "message": "gizli"}}'), "NOT_FOUND")
        self.assertEqual(send.error_status(b'{"error": {"status": "gizli uid"}}'), "")
        self.assertEqual(send.error_status(b"[]"), "")
        self.assertEqual(send.error_status(b'[{"error": {"status": "PERMISSION_DENIED"}}]'), "PERMISSION_DENIED")

    def test_backups_must_be_closed(self):
        def check(**behaviour):
            with mock.patch.object(send, "connect", return_value=mock.Mock(call=mock.Mock(**behaviour))):
                send.require_backups_closed()
        check(side_effect=send.HttpError("x", "PERMISSION_DENIED"))
        with self.assertRaises(send.SendError):
            check(return_value=[{}])
        with self.assertRaises(send.SendError):
            check(side_effect=send.HttpError("x", "UNAVAILABLE"))


class OutputTests(unittest.TestCase):
    def test_counts_are_ranges(self):
        numbers = (0, 1, 9, 10, 99, 100, 999, 1000, 3000)
        self.assertEqual([send.rough(number) for number in numbers],
                         ["0", "1–9", "1–9", "10–99", "10–99", "100–999", "100–999", "1000+", "1000+"])
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            send.print_counts("Sonuç:", {"okunan": 0, "gönderilen": 42, "kaydırılan": 0})
        self.assertEqual(output.getvalue(), "Sonuç:\n  okunan: 0\n  gönderilen: 10–99\n")

    def test_unexpected_error_hides_details(self):
        output = io.StringIO()
        with mock.patch.object(send, "connect", side_effect=RuntimeError("gizli-deger")), \
                contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            self.assertEqual(send.main(["--dry-run"]), 1)
        self.assertEqual(output.getvalue(), "HATA: beklenmeyen RuntimeError\n")


@unittest.skipUnless(shutil.which("curl"), "curl yok")
@mock.patch.dict(os.environ, {"no_proxy": "127.0.0.1"})
class CurlTests(unittest.TestCase):
    """Gerçek curl'ü bu makinedeki geçici sunucuya karşı dener (HTTP/2 hariç)."""

    def test_parallel_requests(self):
        received = {}

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["content-length"]))
                token = self.path.rsplit("/", 1)[1]
                received[token] = (self.path, dict(self.headers), json.loads(body))
                bad = int(token, 16) % 2
                answer = b'{"reason":"BadDeviceToken"}' if bad else b""
                self.send_response(400 if bad else 200)
                self.send_header("content-length", str(len(answer)))
                self.end_headers()
                self.wfile.write(answer)

            def log_message(self, *arguments):
                pass

        class Server(ThreadingHTTPServer):
            request_queue_size = 128  # varsayılan 5, 50 eşzamanlı bağlantıyı reddediyor

        server = Server(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        host = f"http://127.0.0.1:{server.server_port}"
        zone = ZONES["Europe/Istanbul"]
        plans = [send.Plan("send", "n", "t", None, f"{index:064x}", date(2026, 12, 17), zone)
                 for index in range(60)]
        try:
            results = send.push(plans, "J.W.T", "konu", NOW, host, http2=False)
        finally:
            server.shutdown()
            server.server_close()
        expected = [(400, "BadDeviceToken") if index % 2 else (200, "") for index in range(60)]
        self.assertEqual(results, expected)
        path, headers, body = received[f"{7:064x}"]
        self.assertEqual(path, f"/3/device/{7:064x}")
        self.assertEqual(headers["authorization"], "bearer J.W.T")
        self.assertEqual(headers["content-type"], "application/json")
        self.assertEqual(body, send.build_payload(date(2026, 12, 17), zone, NOW))

    def push_one(self, host):
        plan = send.Plan("send", "n", "t", None, TOKEN, date(2026, 12, 17), ZONES["Europe/Istanbul"])
        with mock.patch.multiple(send, CONNECT_TIMEOUT=1, TRANSFER_TIMEOUT=2):
            return send.push([plan], "J.W.T", "konu", NOW, host, http2=False)

    def test_failures_before_and_after_sending(self):
        self.assertEqual(self.push_one("http://127.0.0.1:1"), [send.NOT_SENT])  # 7: kapalı kapı
        with socket.create_server(("127.0.0.1", 0)) as silent:  # bağlanır ama hiç yanıt vermez
            address = f"127.0.0.1:{silent.getsockname()[1]}"
            self.assertEqual(self.push_one(f"https://{address}"), [send.NOT_SENT])  # 28: TLS bitmedi
            self.assertEqual(self.push_one(f"http://{address}"), [send.NO_ANSWER])  # 28: istek gitti

    def test_failure_kinds(self):
        for code in (5, 6, 7, 35):
            self.assertEqual(send.failure_kind(code, 0, 0), send.NOT_SENT)
        self.assertEqual(send.failure_kind(28, 0, 0), send.NOT_SENT)
        for code, appconnect, sent in ((28, 0, 500), (28, 0.2, 0), (52, 0.2, 500), (56, 0.2, 500),
                                       (92, 0, 0), (0, 0, 0)):
            self.assertEqual(send.failure_kind(code, appconnect, sent), send.NO_ANSWER)

    def test_unreadable_config_means_nothing_was_sent(self):
        with mock.patch.object(send, "curl_config", return_value='boyle-bir-secenek-yok = "x"\n'):
            with self.assertRaises(send.SendError):
                self.push_one("http://127.0.0.1:1")


if __name__ == "__main__":
    unittest.main()
