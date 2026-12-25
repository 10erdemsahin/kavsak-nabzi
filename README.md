# Kavşak Nabzı

**Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi**

Kavşak Nabzı, gerçek bir kentsel yol ağındaki bağlantılı sinyalize kavşakların trafik durumunu
gerçek zamanlı veri akışı üzerinden izler ve yoğunluk eşikleri aşıldığında önceden tanımlı sinyal
planları arasında otomatik geçiş yapar. Makine öğrenmesi kullanılmaz; karar mekanizması ölçülebilir
göstergelere dayalı eşik kurallarıdır (hysteresis, ardışık pencere şartı ve minimum kontrol aralığı ile).

## Mimari

```mermaid
flowchart LR
    OSM[OpenStreetMap<br/>gerçek yol ağı] --> SUMO
    SUMO[SUMO<br/>mikroskobik simülasyon] <-->|TraCI| BR[SUMO köprüsü<br/>Python]
    BR -->|traffic.raw| K[(Apache Kafka)]
    K -->|traffic.raw| SP[Spark Structured Streaming<br/>pencere tabanlı göstergeler]
    SP -->|traffic.metrics| K
    K -->|traffic.metrics| DS[Karar servisi<br/>eşik + hysteresis]
    DS -->|traffic.decisions| K
    DS -->|signal.commands| K
    K -->|signal.commands| BR
    BR -->|signal.events| K
    K -->|tüm topic'ler<br/>Kafka engine| CH[(ClickHouse)]
    CH --> GF[Grafana<br/>gerçek zamanlı dashboard]
```

Analiz ve kontrol katmanları birbirinden ayrıdır: Spark yalnızca gösterge hesaplar, kararları
karar servisi verir, kararı SUMO'ya TraCI üzerinden köprü uygular.

| Servis | Görev | Klasör |
|---|---|---|
| `sumo-bridge` | SUMO'yu çalıştırır, şerit ölçümlerini yayınlar, plan komutlarını uygular | `sumo/` |
| `kafka`, `kafka-init` | Olay akışı (KRaft, tek düğüm) ve topic oluşturma | – |
| `spark` | Pencere tabanlı kavşak göstergeleri | `spark/` |
| `decision-service` | Eşik tabanlı plan seçimi | `decision/` |
| `clickhouse` | Zaman serisi depolama (Kafka'dan doğrudan alım) | `clickhouse/` |
| `grafana` | Dashboard | `grafana/` |
| `network-builder`, `demand-generator`, `analysis` | Araçlar (`tools` profili) | `sumo/`, `analysis/` |

### Kafka topic'leri

| Topic | Üreten | Tüketen | İçerik |
|---|---|---|---|
| `traffic.raw` | SUMO köprüsü | Spark, ClickHouse | Şerit bazında anlık ölçüm (araç, duran araç, hız, doluluk, bekleme) |
| `traffic.metrics` | Spark | Karar servisi, ClickHouse | Kavşak x pencere göstergeleri |
| `traffic.decisions` | Karar servisi | ClickHouse | Her penceredeki yoğunluk düzeyi ve karar |
| `signal.commands` | Karar servisi | SUMO köprüsü | Plan değişikliği komutu |
| `signal.events` | SUMO köprüsü | ClickHouse | Uygulanan değişiklik ve uçtan uca gecikme |

Topic ve servis adları `.env` dosyasında tanımlıdır.

## Gereksinimler

- Docker Desktop (Docker Compose v2 ile)
- En az 8 GB RAM önerilir
- İlk derleme için internet bağlantısı (imajlar ve Spark Kafka bağlayıcısı indirilir)

## Hızlı başlangıç

```bash
docker compose up --build
```

Bu komut tüm servisleri başlatır ve `.env` dosyasındaki varsayılan koşuyu
(`SCENARIO=normal`, `CONTROL_MODE=adaptive`) çalıştırır.

| Arayüz | Adres |
|---|---|
| Grafana | http://localhost:3000 (kullanıcı: `admin` / şifre: `admin`) |
| Spark UI | http://localhost:4040 |
| ClickHouse HTTP | http://localhost:8123 |
| Kafka (ana makineden) | `localhost:29092` |

Grafana'da **Kavşak Nabzı – Adaptif Sinyal Kontrolü** panosunu açıp üstteki **Koşu** listesinden
izlemek istediğiniz koşuyu seçin.

Sistemi durdurmak ve tüm verileri silmek için:

```bash
docker compose down -v
```

## Ağın hazırlanması

Yol ağı `config/network.yaml` içindeki `bbox` alanından OpenStreetMap ile indirilir (önce Overpass,
erişilemezse resmi OSM API'si denenir) ve `netconvert`
ile SUMO ağına çevrilir. Üretilen `sumo/network/net.net.xml` depoda tutulur, bu yüzden bu adım
yalnızca konum değiştirildiğinde gerekir.

```bash
docker compose --profile tools run --rm network-builder          # indir + dönüştür + kavşakları listele
docker compose --profile tools run --rm network-builder --list   # sadece kavşakları listele
```

Kontrol edilecek kavşakları sınırlamak için ID'leri `config/network.yaml` → `network.tls_ids`
alanına yazın (boş liste = tüm sinyalize kavşaklar).

Seçilen konum: **İzmit merkez, Kocaeli**. Ağda 5 sinyalize kavşak bulunur. Bunlardan 4'ü aynı aks
üzerinde birbirine 130–300 m mesafededir ve trafik açısından birbirini etkiler.

| Kavşak ID | Giriş kolu | Şerit |
|---|---|---|
| `GS_1295374282` | 2 | 4 |
| `GS_1299918519` | 2 | 4 |
| `GS_cluster_12470859312_2362602486_9650199440` | 3 | 3 |
| `GS_cluster_2361311906_2361311907` | 3 | 7 |
| `GS_cluster_4883607431_8149761648` | 3 | 6 |

## Senaryolar

`config/scenarios.yaml` dosyasında tanımlıdır. Trafik talebi sentetiktir ve tohumdan yeniden
üretilir. Aynı senaryo ve tohum için sabit zamanlı ve adaptif koşular aynı rota dosyalarını kullanır.

| Senaryo | Açıklama |
|---|---|
| `normal` | Sabit taban talep |
| `directional_surge` | Ana yönde 15.–35. dakikalar arasında ani talep artışı |
| `lane_closure_side` | Ana kolda tek şerit kapanması ve yan yoldan yüksek katılım |

Tek bir koşu:

```bash
docker compose run --rm -e SCENARIO=directional_surge -e SEED=2 -e CONTROL_MODE=fixed sumo-bridge
```

## Eşik mantığı

Her pencere için kavşak düzeyinde `queue_avg`, `waiting_avg`, `occupancy_avg` ve `speed_avg`
hesaplanır. Göstergelerden biri `medium` veya `high` eşiğini aşarsa kavşak o düzeye girer.

| Düzey | Plan | Davranış |
|---|---|---|
| LOW | `low` | Yeşil süreler kısaltılır (kısa döngü) |
| MEDIUM | `normal` | Orijinal sabit zamanlı plan |
| HIGH | `high` | Tüm yeşil süreler uzatılır |
| HIGH + tek yön baskın | `favor_<grup>` | Kuyruğun toplandığı yeşil faz uzatılır, diğerleri kısaltılır |

Faz grubu, bir giriş şeridine öncelikli yeşil veren yeşil fazdır. Spark her pencerede grup bazında
kuyruğu (`queue_g0..g3`) da hesaplar. Bir grubun toplam kuyruktaki payı `dominance_ratio` değerini
aşarsa yön öncelikli plan seçilir.

- **Hysteresis:** bir düzeyden çıkmak için göstergenin `eşik x hysteresis_ratio` altına düşmesi gerekir.
- **Ardışık pencere:** plan, hedef düzey `consecutive_windows` pencere boyunca sürerse değişir.
- **Minimum kontrol aralığı:** iki değişiklik arasında en az `min_control_interval` saniye olmalıdır.
- **Yön hysteresis'i:** aktif yön öncelikli planın grubu baskınlığını `switch_margin` kadar
  kaybetmeden veya başka bir grup belirgin şekilde baskın olmadan yön değiştirilmez (salınımı önler).
- Planlar orijinal programın faz yapısını korur; geçişte mevcut faz indeksi korunur.

Tüm eşikler ve planlar `config/network.yaml` dosyasındadır. Kural testleri:

```bash
cd decision && python test_rules.py
```

## Deneyler ve karşılaştırma

```bash
python scripts/run_experiments.py              # 3 senaryo x 2 mod x 3 tohum = 18 koşu
python scripts/run_experiments.py --fast-fixed # sabit zamanlı koşuları hızlandırır
python scripts/run_experiments.py --scenarios normal --seeds 1 --duration 600   # kısa deneme
```

Koşu çıktıları `results/<run_id>/` altına yazılır (`tripinfo.xml`, `summary.xml`, `run_meta.json`).
Analiz sonunda `results/summary/` altında şunlar oluşur:

- `runs.csv`, `summary.csv`: koşu bazında ve ortalama metrikler
- `comparison.csv`, `comparison.md`: adaptif kontrolün sabite göre yüzde değişimi
- `figures/*.png`: karşılaştırma grafikleri

### Docker'sız yerel deneme

Eşik ayarı ve hızlı geliştirme için köprünün `local` modu vardır: Spark'ın pencere hesabı ve karar
kuralları aynı süreçte çalışır, Kafka gerekmez. Resmi sonuçlar Kafka + Spark hattıyla üretilmelidir.

```bash
pip install eclipse-sumo==1.21.0 traci==1.21.0 sumolib==1.21.0 PyYAML pandas matplotlib
python scripts/run_local.py                                    # 3 senaryo x 2 mod, tohum 1
python scripts/run_local.py --scenarios directional_surge --seeds 1 2 3
```

Sonuçlar `results/local/` altına yazılır.

Analizi tek başına çalıştırmak için:

```bash
docker compose --profile tools run --rm analysis
```

### Metrikler

| Boyut | Metrikler | Kaynak |
|---|---|---|
| Trafik | bekleme süresi, kuyruk uzunluğu, seyahat süresi, throughput, ortalama hız, duruş sayısı | SUMO tripinfo, köprü |
| Sistem | uçtan uca gecikme (SUMO ölçümü → planın uygulanması), işlenen kayıt/sn | `signal.events`, ClickHouse |
| Karşılaştırma | sabit ve adaptif arasındaki yüzde değişim | `analysis/compare.py` |

Uçtan uca gecikme aşamalara ayrılır: analiz (Spark), karar ve uygulama. Bu değerler ClickHouse'daki
`signal_events` tablosunda tutulur.

## Yapılandırma

| Dosya | İçerik |
|---|---|
| `.env` | Kafka adresi, topic adları, Spark pencere ayarları, veritabanı bilgileri, varsayılan koşu |
| `config/network.yaml` | Konum, kavşaklar, simülasyon süresi, planlar, eşikler |
| `config/scenarios.yaml` | Senaryolar |

Farklı bir trafik ağı kullanmak için `bbox` alanını değiştirip `network-builder`'ı çalıştırmak yeterlidir.

## Klasör yapısı

```
├── docker-compose.yml
├── .env
├── config/            ağ, plan, eşik ve senaryo yapılandırması
├── sumo/              SUMO köprüsü, ağ üretici, talep üretici
│   ├── app/
│   └── network/       net.net.xml
├── spark/             Spark Structured Streaming işi
├── decision/          karar servisi ve kural testleri
├── clickhouse/init/   şema (Kafka engine + materialized view)
├── grafana/           datasource ve dashboard
├── analysis/          sabit/adaptif karşılaştırma
├── scripts/           deney koşucusu, dashboard üretici
└── results/           koşu çıktıları
```

## Kullanılan veri ve kütüphaneler

- **Harita:** © OpenStreetMap katkıcıları (ODbL), Overpass API ile indirilir
- **Simülasyon:** Eclipse SUMO 1.21 (TraCI, sumolib, randomTrips)
- **Akış:** Apache Kafka 3.8 (KRaft), confluent-kafka-python
- **Analiz:** Apache Spark 3.5.3 Structured Streaming, spark-sql-kafka
- **Depolama:** ClickHouse 24.8
- **Görselleştirme:** Grafana 11.2, grafana-clickhouse-datasource
- **Sonuç analizi:** pandas, matplotlib

## Sorun giderme

- **Dashboard boş:** Koşunun başlamasından sonra ilk pencerelerin oluşması birkaç saniye sürer.
  Üstteki **Koşu** listesinden doğru koşuyu seçin ve zaman aralığını genişletin.
- **Spark watermark nedeniyle veri düşüyor:** `docker compose down -v` ile checkpoint'leri ve
  `results/.event_clock.json` dosyasını birlikte sıfırlayın.
- **Ağda 3'ten az sinyalize kavşak var:** `bbox` alanını genişletip `network-builder`'ı tekrar çalıştırın.
