# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

**Proje adı:** Kavşak Nabzı
**Ders:** Yazılım Geliştirme Laboratuvarı I – Proje II

---

## Özet

Bu çalışmada, gerçek bir kentsel yol ağındaki bağlantılı sinyalize kavşakların trafik durumunu gerçek
zamanlı veri akışı üzerinden izleyen ve sinyal planlarını eşik tabanlı biçimde uyarlayan bir prototip
geliştirilmiştir. SUMO simülasyonundan TraCI ile alınan şerit ölçümleri Apache Kafka'ya aktarılmış,
Spark Structured Streaming ile kısa zaman pencerelerinde kavşak göstergelerine dönüştürülmüş, ayrı bir
karar servisi bu göstergelere eşik kurallarını uygulayarak plan değişikliği kararları üretmiş ve kararlar
TraCI üzerinden simülasyona geri beslenmiştir. Üç senaryo ve üç tohum üzerinde yapılan deneylerde
adaptif kontrol, sabit zamanlı kontrole göre ortalama bekleme süresini senaryoya bağlı olarak %3,9 ile
%28,8, ortalama kuyruk uzunluğunu %3,5 ile %32,2 arasında azaltmıştır.

## 1. Problem tanımı

Sabit zamanlı sinyal planları, talepteki kısa süreli ve bölgesel değişimlere uyum sağlayamaz. Bir yönde
ani talep artışı ya da bir şeridin kapanması gibi durumlarda yeşil süreler gerçek ihtiyaçla örtüşmez,
kuyruklar büyür ve bağlantılı kavşaklara yayılır. Bu projede ele alınan problem, bağlantılı kavşaklardan
üretilen akış verisinin yakın gerçek zamanlı analiz edilmesi ve yoğunluk eşikleri aşıldığında uygun
sinyal planının makine öğrenmesi kullanılmadan, ölçülebilir göstergelere dayalı kurallarla otomatik
seçilmesidir.

**Araştırma soruları**

1. Eşik tabanlı adaptif kontrol, aynı talep altında sabit zamanlı kontrole göre trafik performansını
   (bekleme, kuyruk, seyahat süresi, throughput, hız, duruş) ne ölçüde değiştirir?
2. Veri üretiminden kararın uygulanmasına kadar geçen uçtan uca gecikme ve sistemin işleme kapasitesi nedir?

## 2. Seçilen gerçek konum

- **Konum:** İzmit merkez, Kocaeli
- **Alan (bbox):** 40.7605–40.7690 K, 29.9150–29.9400 D (yaklaşık 2,7 km × 1,5 km)
- **Kaynak:** OpenStreetMap (© OpenStreetMap katkıcıları, ODbL)
- **Dönüştürme:** SUMO `netconvert` (yalnızca binek araç yolları, sinyal tahmini ve kavşak birleştirme)
- **Ağ:** 783 kenar, 5 sinyalize kavşak. Bunlardan 4'ü aynı aks üzerinde 130–300 m aralıklarla yer alır
  ve birbirinin kuyruğunu etkiler.

| Kavşak | Giriş kolu | Şerit | Orijinal döngü |
|---|---|---|---|
| GS_1295374282 | 2 | 4 | 39+6+39+6 sn |
| GS_1299918519 | 2 | 4 | 39+6+39+6 sn |
| GS_cluster_12470859312_… | 3 | 3 | 42+3+42+3 sn |
| GS_cluster_2361311906_… | 3 | 7 | 39+6+39+6 sn |
| GS_cluster_4883607431_… | 3 | 6 | 39+6+39+6 sn |

## 3. Veri ve senaryo hazırlama

Gerçek sayım verisi kullanılmamış, talep kontrollü ve tekrarlanabilir biçimde sentetik olarak
üretilmiştir. Taban talep SUMO `randomTrips` aracıyla (ağ kenarı ağırlıklı, en az 250 m yolculuk,
geçerlilik kontrolü yapılmış) tohum değerine bağlı olarak üretilir. Senaryoya özel ek akışlar,
kavşağın giriş kolları üzerinden otomatik seçilen kenarlardan tanımlanır.

| Senaryo | Tanım | Zaman aralığı |
|---|---|---|
| `normal` | Taban talep (2,5 sn'de bir yolculuk) | 0–3600 sn |
| `directional_surge` | Ana giriş kolundan +900 araç/sa ani talep artışı | 900–2100 sn |
| `lane_closure_side` | Ana kolda tek şerit kapanması ve yan yoldan +500 araç/sa katılım | 600–2700 sn |

Aynı senaryo ve tohum için sabit zamanlı ve adaptif koşular **aynı rota dosyalarını**, aynı
simülasyon süresini ve aynı başlangıç koşullarını kullanır.

## 4. Yazılım mimarisi

Veri akışı:

```
OpenStreetMap -> SUMO <-(TraCI)-> SUMO köprüsü --traffic.raw--> Kafka --> Spark Structured Streaming
                                      ^                                         |
                                      |                                  traffic.metrics
                                signal.commands                                 v
                                      +---------- Karar servisi <------------ Kafka
Kafka (tüm topic'ler) --Kafka engine--> ClickHouse --> Grafana
```

| Katman | Bileşen | Görev |
|---|---|---|
| Simülasyon | SUMO + TraCI köprüsü (Python) | Şerit ölçümü, plan uygulama |
| Akış | Apache Kafka (KRaft) | 5 topic: raw, metrics, decisions, commands, events |
| Analiz | Spark Structured Streaming | Olay zamanına göre pencere göstergeleri |
| Kontrol | Karar servisi (Python) | Eşik kuralları, plan seçimi |
| Depolama | ClickHouse | Kafka engine + materialized view ile zaman serisi |
| Görselleştirme | Grafana | Kavşak durumu, plan, karar zaman çizelgesi, gecikme |
| Orkestrasyon | Docker Compose | Tüm servisler tek komutla |

**Tasarım ilkeleri**

- Analiz ve kontrol ayrıdır: Spark yalnızca gösterge üretir, karar vermez.
- Yapılandırma koddan ayrıdır: topic ve servis adları `.env`, ağ, plan ve eşikler `config/*.yaml` içindedir.
- Ağdan bağımsızdır: planlar her kavşağın orijinal programından türetilir. Farklı bir ağ için yalnızca
  `bbox` değiştirilir.
- Gecikme izlenebilir: her mesaj üretim (`emit_ts`), Spark işleme (`processed_ts`), karar
  (`decided_ts`) ve uygulama (`applied_ts`) zaman damgalarını taşır.

### 4.1 Spark göstergeleri

Pencere: 15 sn tumbling, watermark 5 sn, tetikleme 2 sn. Olay zamanı = koşu tabanı + simülasyon saati.

| Gösterge | Tanım |
|---|---|
| `queue_avg` | Örnek başına kavşaktaki toplam duran araç sayısının ortalaması |
| `waiting_avg` | Araç başına ortalama bekleme süresi (sn) |
| `speed_avg` | Araç ağırlıklı ortalama hız (m/s) |
| `occupancy_avg` | Ortalama şerit doluluğu (%) |
| `queue_g0..g3` | Yeşil faz grubu bazında ortalama duran araç |

## 5. Eşik (threshold) mantığı

| Gösterge | Orta | Yüksek |
|---|---|---|
| Kuyruk (araç) | 4 | 10 |
| Bekleme (sn) | 15 | 40 |
| Doluluk (%) | 10 | 25 |

1. Göstergelerden herhangi biri eşiği aşarsa kavşak o düzeye girer (LOW < MEDIUM < HIGH).
2. **Hysteresis:** bir düzeyden çıkmak için göstergelerin `eşik × 0,8` altına inmesi gerekir.
3. **Plan seçimi:** LOW → `low`, MEDIUM → `normal`, HIGH → `high`. HIGH düzeyinde bir faz grubunun
   kuyruk payı ≥ 0,6 ise o fazı uzatan `favor_<grup>` planı seçilir.
4. **Ardışık pencere:** aynı hedef plan 3 ardışık pencere boyunca önerilmeden değişiklik yapılmaz.
5. **Minimum kontrol aralığı:** iki değişiklik arasında en az 90 simülasyon saniyesi olmalıdır.
6. **Yön hysteresis'i:** aktif yön, payını ±0,15 kadar kaybetmeden değiştirilmez.
7. Plan geçişinde mevcut faz ve fazda geçen süre korunur: yeni plandaki aynı fazın kalan süresi
   `yeni süre − geçen süre` olarak ayarlanır. (İlk sürümde faz sayacı her geçişte sıfırlanıyordu ve bu,
   yoğun senaryolarda adaptif kontrolü sabitten kötü gösteriyordu. Bkz. Bölüm 8.)

| Plan | Yeşil süre çarpanı |
|---|---|
| `low` | ×0,75 |
| `normal` | ×1,0 (orijinal) |
| `high` | ×1,2 |
| `favor_<grup>` | baskın faz ×1,3, diğerleri ×0,9 |

## 6. Deneysel tasarım

- 3 senaryo × 2 kontrol yöntemi × 3 tohum (1, 2, 3) = 18 koşu, her biri 3600 simülasyon saniyesi
- Sabit ve adaptif koşularda rota dosyaları, süre ve başlangıç koşulları aynıdır
- Gerçek zaman çarpanı: 5 (1 duvar saniyesinde 5 simülasyon saniyesi)
- Sonuçlar tohumlar üzerinden ortalama ± standart sapma olarak raporlanır
- Donanım: 16 GB RAM, Windows 11

## 7. Sonuçlar

### 7.1 Trafik performansı

**Ön sonuçlar (yerel döngü, 3 tohum ortalaması).** Bu sonuçlar Kafka/Spark yerine aynı formülleri süreç
içinde uygulayan yerel test modunda (`scripts/run_local.py`) elde edilmiştir. Kesin sonuçlar tam veri
hattıyla tekrarlanacaktır.

| Senaryo | Bekleme sabit → adaptif (sn) | İyileşme | Kuyruk sabit → adaptif (araç) | İyileşme |
|---|---|---|---|---|
| normal | 11,33 → 8,07 | %28,8 | 2,80 → 1,90 | %32,2 |
| directional_surge | 20,03 → 18,06 | %9,8 | 6,47 → 5,75 | %11,1 |
| lane_closure_side | 19,73 → 18,97 | %3,9 | 6,37 → 6,15 | %3,5 |


Tüm metriklerin ayrıntılı karşılaştırması `results/summary/comparison.md` dosyasındadır.

Grafikler: `results/summary/figures/` (bekleme, kuyruk, seyahat süresi, throughput).

### 7.2 Sistem performansı

| Metrik | Değer |
|---|---|
| Koşu başına yayınlanan şerit ölçümü | 79.221 kayıt (3600 sn, 5 kavşak, 22 şerit) |
| Ortalama işleme hızı (yerel döngü) | yaklaşık 1.100 kayıt/sn |
| Adaptif koşu başına plan değişikliği | ortalama 17,3 |

Uçtan uca gecikme (`emit_ts` → `processed_ts` → `decided_ts` → `applied_ts`) ClickHouse'daki
`signal_events` tablosunda aşama aşama kaydedilir ve Grafana panosunda izlenir. Bu ölçümler tam veri
hattı (Kafka + Spark) ile çalıştırıldığında üretilir.

## 8. Tartışma

**Eşik ve plan ayarı süreci.** Parametreler, tek tohumla 7 farklı ayar seti denenerek seçilmiştir
(düşük yoğunluk planı açık/kapalı, yön öncelikli plan açık/kapalı, plan çarpanları, yüksek eşik,
minimum kontrol aralığı). Agresif çarpanlar (×1,6 / ×0,8) yönler arasında salınıma yol açmış;
bunun üzerine yön hysteresis'i eklenmiş ve çarpanlar yumuşatılmıştır.

**Faz sayacı hatası.** İlk sürümde plan geçişi fazın sayacını sıfırlıyordu. Bir koşudaki 20–40 geçişin
her biri mevcut fazı 40 sn'ye kadar uzatıyordu. Şerit kapanması senaryosunda adaptif kontrol bu yüzden
sabitten %14 kötü görünüyordu. Geçen süre korunarak düzeltildikten sonra üç senaryoda da iyileşme elde edildi.

**Senaryolara göre fayda.** En büyük iyileşme normal trafikte görülmüştür (%28,8): düşük yoğunlukta
kısa döngü, kayıp zamanı azaltmıştır. Yönlü talep artışında yön öncelikli planlar kuyruğu %11,1 azaltmıştır.
Şerit kapanmasında iyileşme sınırlıdır (%3,9), çünkü kapalı şeritteki araçlar yeşil verilse de
kapasite kısıtı nedeniyle geçememektedir. Bu durum, kuyruk göstergesinin sinyalle çözülemeyen
tıkanıklığı da içerdiğini göstermektedir.

**Sınırlılıklar.** Talep sentetiktir; Kafka ve Spark tek düğümde çalışmaktadır; plan sayısı önceden
tanımlı ve sınırlıdır; kavşaklar birbirinden bağımsız karar vermektedir.

**Gelecek çalışmalar.** Kavşaklar arası koordinasyon (yeşil dalga), kapasite kısıtını ayırt eden
göstergeler, daha fazla plan ve gerçek sayım verisiyle doğrulama.

## 9. Kullanılan araçlar ve üçüncü taraf kütüphaneler

| Araç / kütüphane | Sürüm | Lisans |
|---|---|---|
| Eclipse SUMO (sumo, netconvert, randomTrips, TraCI, sumolib) | 1.21.0 | EPL-2.0 |
| Apache Kafka | 3.8.0 | Apache-2.0 |
| Apache Spark (Structured Streaming, spark-sql-kafka) | 3.5.3 | Apache-2.0 |
| ClickHouse | 24.8 | Apache-2.0 |
| Grafana + grafana-clickhouse-datasource | 11.2 | AGPL-3.0 / Apache-2.0 |
| confluent-kafka-python | 2.6.0 | Apache-2.0 |
| PyYAML, pandas, matplotlib | – | MIT / BSD / PSF |
| Docker, Docker Compose | – | Apache-2.0 |
| OpenStreetMap verisi | – | ODbL |

## Kaynaklar

[1] P. A. Lopez vd., "Microscopic Traffic Simulation using SUMO," IEEE ITSC, 2018.
[2] Apache Spark, "Structured Streaming Programming Guide," spark.apache.org.
[3] Apache Kafka Documentation, kafka.apache.org.
[4] OpenStreetMap katkıcıları, openstreetmap.org.
