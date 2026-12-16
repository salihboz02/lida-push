# lida-push

LIDA uygulamasının "Günün sorusu" Canlı Etkinliğini (Dinamik Ada) günde bir kez başlatan küçük gönderici.
GitHub Actions 20 dakikada bir çalışır, zamanı gelen kayıtları Firestore'dan okur ve APNs'e yollar.
Kelime ya da ilerleme bilgisi burada yoktur; soruyu telefon kendi içinden çizer.

## Secret'lar (Settings → Secrets and variables → Actions)

| Ad | Değer |
|---|---|
| `APNS_P8` | APNs anahtar dosyasının (.p8) tamamı |
| `APNS_KEY_ID` | Anahtarın 10 karakterlik kimliği |
| `APPLE_TEAM_ID` | 10 karakterlik takım kimliği |
| `APNS_TOPIC` | Uygulamanın paket kimliği |
| `GCP_SA_JSON` | Servis hesabının JSON dosyasının tamamı. Hesabın **hiçbir IAM rolü olmamalı**: yalnız giriş belirteci imzalar |
| `FIREBASE_PROJECT_ID` | Firebase proje kimliği |
| `FIREBASE_API_KEY` | Firebase API anahtarı (uygulama ayar dosyasındaki `API_KEY`; gizli değildir) |

Gönderici Firestore'a `lida-push-sender` adlı Firebase kullanıcısı olarak girer; kurallar ona yalnız bildirim kayıtlarını açar,
kullanıcı yedeklerini açmaz (`check` bunu da dener).

Bu değerler hiçbir dosyaya yazılmaz. Depo ve çalışma günlükleri herkese açıktır.

## Göndermeyi açma

Zamanlanmış çalışma, depo değişkeni `PUSH_ENABLED` tam olarak `true` olmadıkça hiçbir şey göndermez. Önce elle `check` ve
`dry-run` çalıştır; ikisi de sorunsuzsa Settings → Secrets and variables → Actions → **Variables** sekmesinde
`PUSH_ENABLED` = `true` ekle. Durdurmak için değişkeni sil ya da `false` yap. Süresi dolan kayıtları günlük
temizlik (`cleanup`) gönderim kapalıyken de siler (gizlilik metnindeki "yaklaşık 30 gün" buna bağlı). Elle çalıştırma bundan etkilenmez.

## Elle çalıştırma

Actions → Günün sorusu → Run workflow:

- `check`: anahtarları ve Firestore okumasını dener. Apple'ın anahtarı kabul ettiği ancak ilk gerçek gönderimde görülür.
- `dry-run`: kayıtları okur, ne yapılacağını yazar; hiçbir şey göndermez.
- `cleanup`: yalnız süresi dolan kayıtları siler.
- `send`: zamanı gelenleri gönderir (zamanlanmış çalışma da bunu yapar).

Günlükte sayılar yalnız aralık olarak görünür (1–9, 10–99 gibi).

Testler: `python3 -m unittest` (Windows'ta `py -m unittest`).

## 60 gün kuralı

Herkese açık depoda 60 gün hareket olmazsa GitHub zamanlamayı kapatır. Haftalık bir iş bunu önlemeyi dener ama
işe yaradığı kesin değildir. 60 gün dolmadan GitHub e-posta atarsa Actions sayfasında **Enable**'a bas.
