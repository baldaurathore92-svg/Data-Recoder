# Data-Recorder API

हर recorder server (Kotak, Angel या OpenAlgo) की अपनी API है: अपना base URL, अपना token, अपना source name और अपना
local data।

| | |
|---|---|
| Transport | HTTP, केवल loopback या WireGuard पर |
| Authentication | हर source का अलग bearer token |
| Access | Read-only; market data नहीं बदलती, कोई order नहीं भेजती |
| Delivery | Cursor pagination, at-least-once |
| Time zone | Asia/Kolkata (IST) |

Snapshot POST केवल एक backup file बनाता है; बाकी हर endpoint सिर्फ़ पढ़ता है।

## Quick start

```bash
export BASE=http://10.20.0.2:8787
export TOKEN='<source-specific-token>'

curl --fail --silent --show-error -H "Authorization: Bearer $TOKEN" "$BASE/v1/help"
curl --fail --silent --show-error -H "Authorization: Bearer $TOKEN" "$BASE/v1/health"
curl --fail --silent --show-error -H "Authorization: Bearer $TOKEN" "$BASE/v1/calendar"
```

Interactive documentation `GET /docs` (Swagger; **Authorize** में token दें) और `GET /openapi.json` पर है। इन्हें भी केवल
loopback या WireGuard से खोलें। `GET /v1/help` हर endpoint और उसके parameters सीधे server के routes से पढ़कर देता है,
इसलिए वह हमेशा चल रहे code से मेल खाता है।

## Authentication

हर `/v1/*` request में यह header चाहिए:

```http
Authorization: Bearer <token>
```

- Installer token `/etc/data-recorder-SOURCE.env` में बनाता है। हर source का token अलग है; उन्हें अलग रखें।
- Token न हो, गलत हो या non-ASCII हो तो `401`।
- Server पर token configured न हो (32 characters से छोटा) तो `503`।
- Token की तुलना constant-time होती है।

## Conventions

| Item | Format |
|---|---|
| Trade date | `YYYY-MM-DD` |
| Packet time (`ts`, `receive_ts`) | Unix seconds (float) |
| `minute_ts` | Minute की शुरुआत, Unix seconds |
| Market hours, schedule | IST; default `09:15`–`15:30` (`FULL_DEPTH_MARKET_OPEN`/`CLOSE`) |
| Symbol | Uppercase (query में lowercase भी चलता है) |
| Page order | Cursor key ascending |

- हर paginated endpoint पर `1 <= limit <= API_MAX_ROWS` (default `50000`); इससे बाहर की value `422` देती है।
- Numeric cursors (`after_id`, `after_event_id`, `after_minute_ts`) signed 64-bit range में हों; बाहर की value `422`।
- `date` गलत format में हो तो `400`। सही format की असंभव date (जैसे `2026-02-30`) पर `404` आता है, जिसका `detail`
  `not a calendar date` बताता है।

Numeric cursor वाला response:

```json
{
  "source": "kotak",
  "date": "2026-12-24",
  "rows": [],
  "next_after": 12345,
  "count": 0
}
```

Live session में खाली page का अर्थ "अभी नया data नहीं" है, session का अंत नहीं। Cursor वही रखें और polling जारी रखें।
`count < limit` भी session के अंत की गारंटी नहीं है।

## Errors

Error body FastAPI का standard है: `{"detail": "..."}`।

| Status | अर्थ |
|---:|---|
| `400` | गलत date format, उल्टी date range, calendar में 731 से ज़्यादा दिन, अनजान Parquet kind, `series` या `inst_type` |
| `401` | Token नहीं, गलत या non-ASCII |
| `404` | Session, EOD database, snapshot या artifact नहीं मिला, या snapshot record पढ़ा न जा सके। Session न हो तो `detail` कारण बताता है (नीचे) |
| `409` | Unverified EOD या F&O; corporate actions का कोई महीना पढ़ा न गया हो; publish न हुआ, बदला हुआ या unsafe artifact; checksum या size mismatch, या manifest में size न हो; corrupt `.manifest.json`; corrupt, अधूरी या 0-byte SQLite file (हर endpoint पर) |
| `410` | Session की SQLite retention cleanup में हट चुकी है; उसकी Parquet files लें |
| `413` | Artifact `API_MAX_DOWNLOAD_BYTES` (default 20 GiB) से बड़ा |
| `422` | Query parameter गलत या range से बाहर |
| `429` | एक साथ चल रहे downloads की limit (`API_MAX_CONCURRENT_DOWNLOADS`, default 2) भरी है |
| `503` | Server पर token configured नहीं, snapshot GET के समय नया snapshot बन रहा है (`Retry-After: 5`), या SQLite file उस समय locked है |

### Session न मिले तो (`404`)

`/v1/sessions/{day}/...`, `ticks`, `depth`, `price-bands`, `feed-events` और `depth-summary` पर उस दिन कोई recording न हो
तो `detail` बताता है कि क्यों:

| `detail` | अर्थ |
|---|---|
| `session not found: 2026-12-25 is not an NSE trading day: holiday (Christmas)` | छुट्टी; holiday list का comment साथ में |
| `session not found: 2026-12-26 is not an NSE trading day: weekend` | Weekend |
| `session not found: 2026-12-29 is a trading day that has not opened yet` | आगे का trading day, या आज market open से पहले |
| `session missing: 2026-12-24 is an NSE trading day without a recording` | Trading day खुला, पर recording नहीं: **data गायब है** |
| `session not found: not a calendar date` | सही format, असंभव date |

Archive हो चुकी session पर market-data endpoints `410` और `/file` `404` (`session SQLite is archived`) देते हैं; उसकी
Parquet files मिलती रहती हैं।

## Endpoints

| Method | Path | काम |
|---|---|---|
| GET | `/v1/help` | Endpoints, parameters, limits, cursors और missing-data signals |
| GET | `/v1/health` | Recorder की हालत, latest counts और आज का session |
| GET | `/v1/calendar` | NSE trading calendar: हर दिन trading day है या नहीं, क्यों, और उसका session |
| GET | `/v1/sessions` | सभी sessions, नई पहले |
| GET | `/v1/sessions/{day}/manifest` | Live counts या finalized manifest |
| GET | `/v1/ticks` | Ticks |
| GET | `/v1/depth` | Five-level books |
| GET | `/v1/feed-events` | Feed events (gaps, reconnects, warnings) |
| GET | `/v1/price-bands` | Circuit limits (पहला band और बदलाव) |
| GET | `/v1/depth-summary` | बंद one-minute summaries |
| GET | `/v1/eod/health` | EOD verification, गायब trading days और `ready` |
| GET | `/v1/eod` | Verified NSE cash bhavcopy (EQ और BE, सारे columns) |
| GET | `/v1/fo/futures` | हर दिन NSE पर listed futures (उस दिन की F&O list) |
| GET | `/v1/corp-actions` | NSE corporate actions, `adj_factor` के साथ |
| GET | `/v1/sessions/{day}/file` | Finalized SQLite (या optional gzip) |
| GET | `/v1/sessions/{day}/parquet/{kind}` | Verified Parquet file |
| POST | `/v1/sessions/{day}/snapshot` | Live SQLite का consistent backup बनाना |
| GET | `/v1/sessions/{day}/snapshot` | आखिरी snapshot का verified download |

---

## Service

### `GET /v1/help`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/help"
```

```json
{
  "name": "KOTAK Full Depth Data API",
  "version": "1.0.0",
  "source": "kotak",
  "authentication": "Authorization: Bearer <source-specific-token>",
  "documentation": {"interactive": "/docs", "openapi": "/openapi.json", "repository": "API.md"},
  "timezone": "Asia/Kolkata",
  "market_hours": {"open": "09:15", "close": "15:30"},
  "delivery": "at-least-once; commit rows before persisting next_after",
  "limits": {
    "max_rows_per_page": 50000,
    "max_download_bytes": 21474836480,
    "max_concurrent_downloads": 2,
    "calendar_max_days": 731,
    "cursor_range": [-9223372036854775808, 9223372036854775807]
  },
  "cursors": {
    "ticks": ["after_id"],
    "depth": ["after_event_id"],
    "feed_events": ["after_id"],
    "price_bands": ["after_id"],
    "depth_summary": ["after_minute_ts", "after_segment", "after_symbol"],
    "eod": ["after_date", "after_symbol", "after_series"],
    "fo_futures": ["after_date", "after_symbol", "after_inst_type"],
    "corp_actions": ["after_date", "after_symbol", "after_subject"]
  },
  "parquet_kinds": ["ticks", "depth", "summary_1m", "feed_events", "session_meta", "price_bands"],
  "calendar_reasons": [null, "weekend", "holiday", "special_session"],
  "session_states": {"finalized": "...", "archived": "...", "live": "...", "unpublished": "...", "pending": "...", "missing": "..."},
  "missing_data": {"days": "...", "gaps": "...", "minutes": "...", "eod": "..."},
  "endpoints": [
    {"method": "GET", "path": "/v1/help", "summary": "Show API usage and cursor help", "path_params": [], "query": []},
    {
      "method": "GET",
      "path": "/v1/ticks",
      "summary": "Page normalized ticks",
      "path_params": [],
      "query": [
        {"name": "date", "required": true, "default": null},
        {"name": "after_id", "required": false, "default": 0},
        {"name": "limit", "required": false, "default": 10000},
        {"name": "symbol", "required": false, "default": null}
      ]
    },
    "..."
  ]
}
```

- `endpoints` server के routes से बनता है, हाथ से नहीं लिखा जाता: हर endpoint का method, path, काम, path parameters और
  query parameters (ज़रूरी है या नहीं, default क्या है)।
- `limits` server की असली settings (`API_MAX_ROWS`, `API_MAX_DOWNLOAD_BYTES`, `API_MAX_CONCURRENT_DOWNLOADS`) दिखाता है।
- `session_states` और `missing_data` के पूरे अर्थ नीचे `/v1/calendar` और "गायब data कैसे पहचानें" में हैं।

### `GET /v1/health`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/health"
```

सबसे नई session file की हालत:

| `status` | अर्थ |
|---|---|
| `empty` | अभी कोई recording file नहीं |
| `ok` | NSE trading day के market hours में हाल का packet मिला |
| `stale` | Trading day के market hours में आखिरी packet `API_STALE_TICK_SEC` (default 120 s) से पुराना, या अभी तक कोई packet नहीं |
| `closed` | Market hours के बाहर, weekend, या `data/nse_holidays.txt` की छुट्टी |

```text
source, status, trade_date, file, size_bytes, finalized
tick_count, depth_count, depth_coverage_pct, first_ts, last_ts
last_tick_age_sec, api_time, holiday, today_session
```

- `holiday`: आज holiday list में है और special session नहीं है।
- `today_session`: आज का `/v1/calendar` session (`live`, `pending`, `missing`, `null` …)। Trading day पर market open के
  बाद भी `missing` हो, तो आज की recording शुरू नहीं हुई, भले ही `trade_date` कल की file दिखाए।
- Session publish हो चुकी हो तो manifest के बाकी fields भी आते हैं (नीचे manifest देखें)।
- Session में अभी कोई tick नहीं हो तो `first_ts`, `last_ts` और `last_tick_age_sec` `null` होते हैं।
- Live session में `depth_coverage_pct` अब तक के CASH/FUT ticks पर गिना जाता है।
- सबसे नई session का `.manifest.json` या SQLite file corrupt हो तो `409`।

### `GET /v1/calendar`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/calendar?start=2026-12-21&end=2026-12-29"
```

| Query | Default | अर्थ |
|---|---|---|
| `start` | आज से 30 दिन पहले | पहला दिन, `YYYY-MM-DD` |
| `end` | आज से 30 दिन बाद | आखिरी दिन; एक request में अधिकतम 731 दिन |

```json
{
  "source": "kotak",
  "timezone": "Asia/Kolkata",
  "start": "2026-12-21",
  "end": "2026-12-29",
  "holiday_list_years": [2026],
  "missing_sessions": ["2026-12-24"],
  "days": [
    {"date": "2026-12-24", "weekday": "Thursday", "trading_day": true, "reason": null, "description": null,
     "open_time": "09:15", "close_time": "15:30", "session": "missing"},
    {"date": "2026-12-25", "weekday": "Friday", "trading_day": false, "reason": "holiday",
     "description": "Christmas", "open_time": null, "close_time": null, "session": null}
  ]
}
```

| Field | Values |
|---|---|
| `trading_day` | `true`: weekday जो holiday list में नहीं, या special session |
| `reason` | `null` (आम trading day), `weekend`, `holiday`, `special_session` |
| `description` | Calendar file की उस line का comment (जैसे `Christmas`), नहीं तो `null` |
| `open_time`, `close_time` | Trading day पर market hours (IST), नहीं तो `null` |
| `session` | इस recorder के पास उस दिन का क्या है (नीचे) |

| `session` | अर्थ |
|---|---|
| `finalized` | Manifest publish, SQLite मौजूद |
| `archived` | Manifest publish, SQLite retention में हटी; Parquet files मिलती हैं |
| `live` | आज की SQLite, recorder चल रहा है |
| `unpublished` | SQLite है पर manifest नहीं (finalize बाकी या fail) |
| `pending` | Trading day जो अभी खुला नहीं (आज market open से पहले, या आगे का दिन) |
| `missing` | Trading day जो खुल चुका, पर कोई recording नहीं |
| `null` | Trading day नहीं, और कुछ record नहीं हुआ |

- `missing_sessions`: इस range की सभी `missing` dates।
- `holiday_list_years`: जिन सालों की छुट्टियाँ list में हैं। जिस साल की list नहीं, उसके weekdays trading day दिखते हैं,
  जो बाद में गलत निकल सकते हैं।
- Calendar वही files पढ़ता है जो recorders पढ़ते हैं: `data/nse_holidays.txt` (NSE से अपने-आप भरती है) और
  `data/nse_special_sessions.txt` (weekend या छुट्टी का सामान्य-समय session; हाथ से)। Special session holiday list पर भारी
  पड़ता है।

---

## Sessions

### `GET /v1/sessions`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/sessions"
```

सभी sessions, नई date पहले; हर entry एक manifest (नीचे) या live counts है। Finalized sessions में SQLite और Parquet files के
size और SHA-256 होते हैं, और manual gzip बना हो तो उसकी जानकारी भी। कोई session file या manifest पढ़ा न जा सके तो endpoint
fail नहीं होता; उस date की entry में `"error": "unreadable: ..."` आता है। यह list सिर्फ़ मौजूद sessions दिखाती है; कौन-सा
trading day गायब है, यह `/v1/calendar` बताता है।

### `GET /v1/sessions/{day}/manifest`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/sessions/2026-12-24/manifest"
```

Live session पर current counts और `finalized=false`। Finalized manifest publication का अंतिम निशान है: सारी files लिखे जाने
के बाद ही यह atomic तरीके से लिखा जाता है। Manifest पढ़ा न जा सके या JSON object न हो तो `409`।

```text
source, trade_date, schema_version, finalized, integrity
file, size_bytes, sha256
gzip_file, gzip_size_bytes, gzip_sha256        (optional; scheduled finalize gzip नहीं बनाता)
tick_count, depth_count, summary_count, valid_depth_count, price_band_count
depth_coverage_pct, first_ts, last_ts
parquet.{kind}.{file, rows, size_bytes, sha256, compression, lossless_sqlite_values}
```

---

## Market data

### `GET /v1/ticks`

| Query | Default | अर्थ |
|---|---:|---|
| `date` | required | Trade date |
| `after_id` | `0` | केवल `id > after_id` |
| `limit` | `10000` | `1..API_MAX_ROWS` |
| `symbol` | सभी | एक symbol |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/ticks?date=2026-12-24&after_id=0&limit=10000"
```

```text
id, ts, segment, symbol, ltp, cum_vol, atp
best_bid, best_ask, oi, prev_close, day_high, day_low, last_traded_qty
```

- `id` पूरे session की event ID है; depth और price bands इसी से जुड़ते हैं।
- हर stored tick में `ltp > 0`, और `cum_vol` और `oi` negative नहीं होते। Partial packet के missing fields उसी symbol की
  पिछली value से भरे होते हैं। ATP, bid/ask, previous close या day high/low में `0` का अर्थ "नहीं आया" है।
- Packet में book हो और एक side खाली हो (जैसे upper circuit पर seller नहीं), तो उस side का `best_bid`/`best_ask` `0` है।
- `last_traded_qty` केवल उसी packet की last trade quantity है (Kotak `last_trade_qty`, Angel `last_traded_quantity`,
  OpenAlgo में plugin के अनुसार `ltq`/`last_traded_quantity`/`last_trade_qty`)। यह पिछले packet से कभी नहीं भरी जाती।
  Field न आए, गलत हो या range से बाहर हो तो `null`; broker ने `0` भेजा तो `0`; INDEX में हमेशा `null`।
- `last_traded_qty` Delta-V नहीं है, क्योंकि दो packets के बीच कई trades हो सकते हैं। Volume के लिए `cum_vol` का अंतर लें।

Dedup key: `(source, trade_date, id)`।

### `GET /v1/depth`

| Query | Default | अर्थ |
|---|---:|---|
| `date` | required | Trade date |
| `after_event_id` | `0` | केवल `event_id > after_event_id` |
| `limit` | `5000` | `1..API_MAX_ROWS` |
| `symbol` | सभी | एक symbol |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/depth?date=2026-12-24&after_event_id=0&limit=5000"
```

```text
event_id, receive_ts, exchange_ts, segment, symbol, token, sequence_number
levels_received, nonzero_bid_levels, nonzero_ask_levels, total_buy_qty, total_sell_qty, book_valid
bid_price_1..5, bid_qty_1..5, bid_orders_1..5
ask_price_1..5, ask_qty_1..5, ask_orders_1..5
```

- `event_id = ticks.id`।
- Crossed, one-sided या malformed book जैसी आई वैसी रहती है, `book_valid=0` के साथ।
- Exchange time, sequence या totals पढ़ने लायक न हों तो वे `null` होते हैं।

Dedup key: `(source, trade_date, event_id)`।

### `GET /v1/feed-events`

| Query | Default |
|---|---:|
| `date` | required |
| `after_id` | `0` |
| `limit` | `5000` (`1..API_MAX_ROWS`) |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/feed-events?date=2026-12-24&after_id=0&limit=5000"
```

Fields: `id`, `ts`, `event_type`, `gap_sec`, `message`।

| `event_type` | अर्थ |
|---|---|
| `CONNECT` | Recorder process ने recording शुरू की (OpenAlgo में: process का पहला सफल authentication) |
| `DISCONNECT` | Feed टूटा; `ts` gap की शुरुआत है, जिसमें pre-open का समय नहीं गिना जाता |
| `RECONNECT` | Feed वापस आया; `gap_sec` सबसे नए DISCONNECT से, इसलिए एक outage के seconds दो बार नहीं गिने जाते |
| `RESTART_GAP` | Recorder process restart के बीच का gap |
| `STALE_FEED` | OpenAlgo: subscribed feed market hours में चुप रहा; reconnect से पहले |
| `FEED_WARNING` | खराब packet या message: पहले 20 अलग-अलग, उससे ज़्यादा हों तो session बंद होने पर कुल गिनती |
| `FEED_ERROR` | OpenAlgo: socket error या proxy का error frame |
| `AUTH_ERROR` | OpenAlgo: authentication refuse हुआ |
| `SUBSCRIPTION_ERROR` | OpenAlgo: subscription acknowledgement fail, अधूरा या malformed |
| `SESSION_END` | Session बंद हुआ |

Dedup key: `(source, trade_date, id)`।

### `GET /v1/price-bands`

Live feed की upper और lower circuit limits। Row केवल दो समय पर बनती है: किसी `(segment, symbol)` का पहला valid band
(`reason=session_start`), और उसके बाद हर असली बदलाव (`reason=changed`)।

| Query | Default | अर्थ |
|---|---:|---|
| `date` | required | Trade date |
| `after_id` | `0` | केवल `id > after_id` |
| `limit` | `5000` | `1..API_MAX_ROWS` |
| `symbol` | सभी | एक symbol |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/price-bands?date=2026-12-24&after_id=0&limit=5000"
```

```text
id, event_id, ts, segment, symbol, upper_circuit, lower_circuit, reason
```

- `event_id` उस tick का `id` है जिसमें यह band आया; `ts` receive time है।
- `0`, `null`, खाली, negative, non-finite, आधे paise से छोटा, या उल्टा band (`upper <= lower`) "नहीं भेजा" माना जाता है,
  बदलाव नहीं।
- तुलना integer paise में होती है, इसलिए float की छोटी गड़बड़ी नई row नहीं बनाती।
- INDEX के bands नहीं होते। CASH और FUT के bands अलग रहते हैं।
- Recorder restart पर हर symbol का आखिरी band पढ़ा जाता है, इसलिए वही band दोबारा नहीं लिखा जाता।
- Angel में circuit limits केवल SNAP_QUOTE packets में आती हैं; OpenAlgo में यह broker plugin पर निर्भर है।

किसी समय `t` पर band: उस symbol की वह आखिरी row जिसका `ts <= t` हो। Dedup key: `(source, trade_date, id)`।

### `GET /v1/depth-summary`

केवल बंद और immutable minutes। Writer का committed watermark `closed_before` तय करता है कि कौन-से minutes published हैं।
किसी minute का पहला packet, idle clock या disconnect पिछले minutes को सभी symbols के लिए एक transaction में बंद करता है और
उसी transaction में watermark बढ़ाता है। Endpoint केवल `minute_ts < closed_before` rows देता है, इसलिए cursor के पीछे कोई
row बाद में नहीं आती और published row restart पर नहीं बदलती।

Publish का समय:

- Live feed में अगले minute के पहले packet के साथ।
- Feed चुप हो तो minute खत्म होने के 40 seconds बाद (`SUMMARY_IDLE_GRACE_SEC`)। यह सबसे धीमे outage detector से लंबा है,
  ताकि outage वाले minute को `missing_data_flag=1` मिले।
- Disconnect पर, उस समय तक बंद हो चुके minutes।
- आखिरी minute session बंद होने पर।

| Query | Default |
|---|---:|
| `date` | required |
| `after_minute_ts` | `0` |
| `after_segment` | खाली |
| `after_symbol` | खाली |
| `limit` | `5000` (`1..API_MAX_ROWS`) |
| `symbol` | सभी |

```bash
curl -H "Authorization: Bearer $TOKEN" \
  "$BASE/v1/depth-summary?date=2026-12-24&after_minute_ts=0&after_segment=&after_symbol="
```

```json
{"next_after": {"minute_ts": 1798151400, "segment": "CASH", "symbol": "SBIN"}}
```

```text
Identity:   minute_ts, segment, symbol, first_event_id, last_event_id
Coverage:   packet_count, depth_packet_count, invalid_book_count, observed_seconds, missing_data_flag
Price:      open, high, low, close, volume_start, volume_end, volume_delta, interval_vwap, atp_close
Spread:     spread_bps_time_avg, spread_bps_packet_p90, spread_bps_max
Book:       bid_value_top5_time_avg, ask_value_top5_time_avg, book_imbalance_time_avg, book_imbalance_close
Activity:   bid/ask_avg_order_size_time_avg, bid/ask_update_count, bid/ask_cancel_candidate_count,
            bid/ask_refill_candidate_count, estimated_buy/sell_aggressor_volume, liquidity_collapse_count
```

- `missing_data_flag=1`: disconnect या restart gap, कोई packet नहीं, या (INDEX छोड़कर) 45 seconds से कम valid-book
  observation। INDEX में depth नहीं होती, इसलिए उस पर observation नियम लागू नहीं।
- `observed_seconds` कभी 60 से ज़्यादा नहीं होता।

Dedup key: `(source, minute_ts, segment, symbol)`।

---

## EOD

EOD data NSE की official files से आता है, एक ही loader (`eod_loader.py`, रोज़ 18:45 और 20:15 IST) से:

| Dataset | NSE source | Endpoint |
|---|---|---|
| Cash bhavcopy | `sec_bhavdata_full` (EQ और BE series, सारे columns) | `/v1/eod` |
| F&O futures | F&O bhavcopy (UDiFF; उससे पहले के दिनों के लिए पुरानी `fo…bhav` file; जिस दिन NSE के पास दोनों नहीं, उस दिन F&O market activity report) | `/v1/fo/futures` |
| Corporate actions | NSE corporate actions list | `/v1/corp-actions` |

हर trading day की cash और F&O file पूरी जाँच के बाद ही store होती है; आधी या खराब file पूरी reject होती है।

### `GET /v1/eod/health`

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/eod/health"
```

```json
{
  "source": "kotak",
  "status": "ok",
  "latest_trading_day": "2026-12-24",
  "ready_for": "2026-12-24",
  "ready": true,
  "cash": {"rows": 2981, "verified_sessions": 250, "incomplete_sessions": 0, "first_date": "2025-12-01",
           "last_date": "2026-12-24", "age_days": 0, "missing_trading_days": []},
  "fo": {"rows": 224, "verified_sessions": 250, "incomplete_sessions": 0, "first_date": "2025-12-01",
         "last_date": "2026-12-24", "age_days": 0, "missing_trading_days": []},
  "corp_actions": {"rows": 1840, "months_from": "2025-12", "months_to": "2027-01", "last_sync_ts": 1798216200.0}
}
```

| Field | अर्थ |
|---|---|
| `latest_trading_day` | सबसे नया trading day जिसका market बंद हो चुका: market close (15:30) के बाद आज, उससे पहले पिछला trading day |
| `ready_for` | सबसे नया दिन जिसके लिए cash और F&O दोनों verified हैं, उससे पहले कोई trading day गायब नहीं, और corporate actions उस दिन या उसके बाद पढ़े गए |
| `ready` | `ready_for == latest_trading_day`: आज का पूरा EOD data तैयार है |
| `missing_trading_days` | पिछले 45 दिनों (पहली stored date से पहले नहीं) के वे trading days जिनका verified session नहीं। Weekend और छुट्टियाँ नहीं गिनी जातीं; special sessions गिने जाते हैं। आज का दिन `EOD_TODAY_DEADLINE` (default 20:00 IST) के बाद ही गिना जाता है |
| `incomplete_sessions` | Stored sessions जो verification में fail हैं (record अधूरा, row count न मिले, या rows बिना record) |

| `status` | अर्थ |
|---|---|
| `empty` | Database या cash table अभी नहीं, या उसमें कोई row नहीं |
| `ok` | Cash और F&O के सारे stored sessions verified, कोई trading day गायब नहीं, और latest cash session 5 दिन से नया |
| `stale` | ऊपर जैसा, पर latest cash session 5 दिन से पुराना |
| `incomplete` | Cash या F&O में कोई session fail, या कोई trading day गायब |

Scanner या कोई भी EOD consumer `ready=true` होने पर ही उस दिन का data इस्तेमाल करे। NSE की file देर से आए तो `ready`
`false` रहता है; थोड़ी देर बाद फिर पूछें।

### `GET /v1/eod`

Verified cash bhavcopy। कोई भी stored cash session verification में fail हो तो पूरा endpoint `409` देता है।

| Query | Default | अर्थ |
|---|---:|---|
| `start` | — | इस date से (inclusive) |
| `end` | — | इस date तक (inclusive) |
| `symbol` | सभी | एक या कई symbols, comma से (`TCS,INFY`) |
| `series` | `EQ,BE` | `EQ`, `BE` या दोनों |
| `after_date`, `after_symbol`, `after_series` | खाली | Cursor |
| `limit` | `5000` | `1..API_MAX_ROWS` |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/eod?start=2026-01-01&end=2026-12-31&limit=5000"
```

```text
trade_date, symbol, series, prev_close, open, high, low, last_price, close, avg_price,
tot_vol, turnover_lacs, no_of_trades, deliv_qty, deliv_pct
```

- Values NSE की file जैसी ही हैं, बिना किसी adjustment के। `avg_price` NSE का दिन का VWAP है, `turnover_lacs` लाख रुपये में।
- BE series (trade-for-trade) में हर trade delivery होती है, इसलिए NSE उसकी delivery columns खाली छोड़ता है: वहाँ
  `deliv_qty` और `deliv_pct` `null` हैं।
- `prev_close` NSE का पिछला close है; bonus या split के ex-date पर भी यह adjust नहीं होता। Adjustment के लिए
  `/v1/corp-actions` का `adj_factor` लें।
- Weekend या छुट्टी पर NSE का session हुआ हो (Muhurat, budget शनिवार), तो वह दिन भी यहाँ आता है।
- `avg_price` `null` है जहाँ NSE ने `0.00` दिया (GTLINFRA, 2020-07-13)। 2021-11-04 (Muhurat) की full bhavcopy NSE के पास नहीं
  है; उस दिन की rows पुरानी cash bhavcopy से हैं, इसलिए वहाँ `avg_price`, `deliv_qty` और `deliv_pct` `null` हैं।

Cursor: `{"next_after": {"trade_date": "2026-12-24", "symbol": "SBIN", "series": "EQ"}}`।
Dedup key: `(trade_date, symbol, series)`।

### `GET /v1/fo/futures`

हर दिन NSE पर listed futures, उसी दिन की F&O bhavcopy से। किसी दिन की stock futures (`STF`) की list उस दिन की असली F&O
list है, इसलिए backtest में भी हर दिन की सही list मिलती है। कोई stored F&O session fail हो तो `409`।

| Query | Default | अर्थ |
|---|---:|---|
| `date` | — | एक दिन (`start = end`) |
| `start`, `end` | — | Date range (inclusive) |
| `symbol` | सभी | एक या कई symbols, comma से |
| `inst_type` | दोनों | `STF` (stock future), `IDF` (index future) |
| `after_date`, `after_symbol`, `after_inst_type` | खाली | Cursor |
| `limit` | `5000` | `1..API_MAX_ROWS` |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/fo/futures?date=2026-12-24&inst_type=STF"
```

```text
trade_date, symbol, inst_type, near_expiry, dte, near_close, underlying_close, basis_pct,
near_oi, near_oi_change, total_oi, total_oi_change, contracts, rollover_pct
```

- `near_*`: सबसे पास की expiry का contract। `total_*`: उस symbol की सारी expiries का जोड़। `contracts`: कितनी expiries।
- `rollover_pct = (total_oi - near_oi) / total_oi × 100`; `basis_pct = (near_close - underlying_close) / underlying_close × 100`।
- पुरानी F&O file (UDiFF से पहले के दिन) में underlying price नहीं होता; वहाँ `underlying_close` और `basis_pct` `null` हैं।
- जिस दिन NSE के archive में कोई F&O bhavcopy नहीं (2021-03-30), उस दिन की rows F&O market activity report से हैं: close
  और OI वही, पर `near_oi_change` और `total_oi_change` `null`, और `contracts` में केवल वे expiries जिनमें trade हुआ।

Cursor: `{"next_after": {"trade_date": "...", "symbol": "...", "inst_type": "STF"}}`।
Dedup key: `(trade_date, symbol, inst_type)`।

### `GET /v1/corp-actions`

NSE की corporate actions list, ex-date के हिसाब से। Loader पहली stored cash date के महीने से अगले महीने तक हर महीना एक बार
पढ़ता है, और पिछला, चालू और अगला महीना हर run पर दोबारा। माँगी गई range का कोई महीना कभी पढ़ा न गया हो तो `409`।

| Query | Default | अर्थ |
|---|---:|---|
| `start`, `end` | पढ़े गए सारे महीने | Ex-date range (inclusive) |
| `symbol` | सभी | एक या कई symbols, comma से |
| `kind` | सभी | एक या कई kinds, comma से |
| `after_date`, `after_symbol`, `after_subject` | खाली | Cursor |
| `limit` | `5000` | `1..API_MAX_ROWS` |

```bash
curl -H "Authorization: Bearer $TOKEN" "$BASE/v1/corp-actions?start=2026-11-01&end=2026-12-31&kind=bonus,split"
```

```text
ex_date, symbol, subject, series, kind, ratio_new, ratio_old, face_from, face_to, amount,
record_date, company, isin, adj_factor
```

| `kind` | Numbers |
|---|---|
| `bonus` | `ratio_new:ratio_old` (जैसे `Bonus 1:2` → 1 नया हर 2 पर) |
| `split`, `consolidation` | `face_from` → `face_to` (face value, रुपये) |
| `dividend`, `special_dividend` | `amount` रुपये प्रति share (subject में कई हों तो जोड़) |
| `distribution` | InvIT/REIT payout; `amount` कुल रुपये प्रति unit |
| `rights`, `demerger`, `capital_reduction`, `buyback`, `meeting`, `other` | सिर्फ़ `subject` |

`adj_factor`: ex-date से पहले के prices को किससे गुणा करें, ताकि वे ex-date के बाद वाले prices से मिलें।

| `kind` | `adj_factor` |
|---|---|
| `bonus` | `ratio_old / (ratio_new + ratio_old)` (1:1 → 0.5) |
| `split`, `consolidation` | `face_to / face_from` (10 → 2 → 0.2) |
| `dividend`, `special_dividend`, `distribution` | `(P - amount) / P`, P = उसी ex-date की bhavcopy का `prev_close`; वह दिन stored न हो तो `null` |
| बाकी | `null` |

एक ही दिन कई actions हों (जैसे bonus और split साथ), तो हर एक की अपनी row और अपना factor होता है; consumer उन्हें गुणा करे।
`subject` NSE का असली text है; `kind` और numbers उसी से निकाले जाते हैं।

Cursor: `{"next_after": {"ex_date": "...", "symbol": "...", "subject": "..."}}`।
Dedup key: `(ex_date, symbol, subject)`।

---

## Files

सभी downloads एक ही तरह verify होते हैं:

1. Manifest या record में checksum हो, और size एक non-negative integer हो; नहीं तो `409`।
2. Server file को directory descriptor के सापेक्ष `O_NOFOLLOW` से खोलता है, इसलिए symlink उसे कहीं और नहीं ले जा सकता।
3. उसी descriptor पर जाँचता है कि file regular है और उसका size दर्ज size से मिलता है। Directory या दूसरी तरह की file
   `409` पाती है।
4. उसी descriptor पर SHA-256 मिलाता है और वही descriptor stream करता है। Disk पर कोई copy नहीं बनती, और path बाद में बदल
   जाए तो भी verified file ही जाती है।

- Hash पूरा होने से पहले कोई byte नहीं भेजा जाता, इसलिए कई GB की file पर पहला byte आने में कुछ seconds लग सकते हैं।
  Client का read timeout उसी हिसाब से रखें।
- Size limit (`413`) और एक साथ downloads की limit (`429`) लागू हैं। Client stream शुरू होने से पहले disconnect हो जाए तो भी
  download slot और descriptor खाली होते हैं; किसी rejection पर descriptor खुला नहीं रहता।
- Binary files gzip-compress नहीं होतीं और `Content-Length` सही रहता है।
- Consumer downloaded bytes का SHA-256 खुद भी मिलाए।

### `GET /v1/sessions/{day}/file`

```bash
curl --fail --remote-name --remote-header-name \
  -H "Authorization: Bearer $TOKEN" "$BASE/v1/sessions/2026-12-24/file"
```

Finalized session की standalone, verified SQLite file। यह rollback-journal mode में है, इसलिए खोलने के लिए `-wal`/`-shm`
नहीं चाहिए। Manifest में gzip हो तो `.db.gz` आती है (scheduled finalize gzip नहीं बनाता)।

| Status | कब |
|---:|---|
| `404` | उस दिन कोई recording नहीं (कारण `detail` में), या SQLite archive हो चुकी और gzip नहीं |
| `409` | Session live है या publish नहीं हुई; manifest corrupt; finalize के बाद DB दोबारा खुला (नए manifest का इंतज़ार करें); SQLite पढ़ी न जा सके |

Retention cleanup के बाद SQLite नहीं रहती; manifest में gzip हो और `.db.gz` बची हो तो verified `.db.gz` आती रहती है।

### `GET /v1/sessions/{day}/parquet/{kind}`

```text
kind = ticks | depth | summary_1m | feed_events | session_meta | price_bands
```

```bash
curl --fail -H "Authorization: Bearer $TOKEN" -o ticks.parquet \
  "$BASE/v1/sessions/2026-12-24/parquet/ticks"
```

- हर finalized session में छह files होती हैं, जिस दिन कोई circuit band न आया हो उस दिन भी (खाली `price_bands`)।
- Parquet में SQLite की values बिना बदलाव हैं: INTEGER → int64, REAL → float64, TEXT → string, और nullable columns
  nullable रहते हैं।

| Status | कब |
|---:|---|
| `400` | अनजान `kind` |
| `404` | Session अभी publish नहीं हुई (`finalized manifest not found`), manifest में यह kind नहीं, या उस दिन कोई recording नहीं (कारण `detail` में) |
| `409` | Manifest corrupt, उसकी Parquet entry गलत (जैसे खाली file name), या file manifest से न मिले |

### `POST /v1/sessions/{day}/snapshot`

```bash
curl -X POST -H "Authorization: Bearer $TOKEN" "$BASE/v1/sessions/2026-12-24/snapshot"
```

Live SQLite का integrity-checked backup, rollback-journal mode में। Size और SHA-256 एक record में दर्ज होते हैं, जिससे GET
download को मिलाता है।

```json
{
  "source": "kotak",
  "date": "2026-12-24",
  "file": "kotak_full_2026-12-24.snapshot.db",
  "size_bytes": 65536,
  "sha256": "..."
}
```

| Status | कब |
|---:|---|
| `404` | उस दिन कोई recording नहीं (कारण `detail` में) |
| `409` | Live SQLite corrupt; integrity check fail |
| `410` | SQLite archive हो चुकी |

एक समय में एक ही snapshot बनता है; उसी समय आया दूसरा POST पहले के पूरा होने तक रुकता है। Live `.db`, `-wal` और `-shm`
files सीधे copy न करें।

### `GET /v1/sessions/{day}/snapshot`

```bash
curl --fail -H "Authorization: Bearer $TOKEN" -o snapshot.db "$BASE/v1/sessions/2026-12-24/snapshot"
```

आखिरी बनाया गया snapshot, ऊपर लिखे verified download से।

| Status | कब |
|---:|---|
| `404` | POST नहीं हुआ, या snapshot record पढ़ा न जा सके या JSON object न हो |
| `409` | Snapshot file record से न मिले, missing हो या symlink हो |
| `503` | उसी समय नया snapshot बन रहा है; `Retry-After: 5` |

Snapshot हर POST पर बदलता है, इसलिए POST response का checksum रखें। पूरे दिन के data के लिए Parquet बेहतर है।

---

## गायब data कैसे पहचानें

| सवाल | कहाँ देखें |
|---|---|
| कौन-से trading days की recording नहीं है? | `/v1/calendar` में `session=missing`, या उसका `missing_sessions` |
| आज recording चल रही है? | `/v1/health`: `today_session=live` और `status=ok`; trading day पर `missing` या `stale` गड़बड़ी है |
| किसी दिन का data क्यों नहीं? | उस दिन के किसी endpoint का `404` `detail`: holiday, weekend, अभी खुला नहीं, या `session missing` |
| दिन के अंदर feed कब टूटा? | `/v1/feed-events`: `DISCONNECT` से `RECONNECT` (`gap_sec`), `RESTART_GAP`, `STALE_FEED` |
| किस minute का data अधूरा है? | `/v1/depth-summary`: `missing_data_flag=1`, साथ में `packet_count` और `observed_seconds` |
| कौन-से दिन की EOD या F&O file नहीं आई? | `/v1/eod/health`: `cash.missing_trading_days`, `fo.missing_trading_days`; तब `status=incomplete` |
| कोई stored EOD दिन खराब है? | `/v1/eod/health`: `status=incomplete` और `incomplete_sessions`; `/v1/eod` या `/v1/fo/futures` तब `409` देते हैं |
| आज का पूरा EOD data तैयार है? | `/v1/eod/health`: `ready=true` (`ready_for == latest_trading_day`) |

`/v1/help` का `missing_data` field यही सूची संक्षेप में देता है।

---

## Consumer कैसे लिखें

हर source और trade date के cursors अलग रखें:

```text
ticks        -> after_id
depth        -> after_event_id
price bands  -> after_id
feed events  -> after_id
summary      -> after_minute_ts + after_segment + after_symbol
EOD          -> after_date + after_symbol + after_series
F&O futures  -> after_date + after_symbol + after_inst_type
corp actions -> after_date + after_symbol + after_subject
```

हर page के लिए:

1. Saved cursor से page लें।
2. Rows को एक transaction में insert/upsert करें (dedup key से)।
3. Transaction commit करें।
4. Commit के बाद ही पूरा `next_after` save करें।
5. खाली page पर cursor न बदलें; थोड़ी देर बाद फिर poll करें।

Finalized manifest आने के बाद पूरे दिन का data Parquet से लें और checksum मिलाएँ। रोज़ एक बार `/v1/calendar` देखकर
`missing` दिनों को दर्ज करें, ताकि गायब दिन चुपचाप न छूटें।

### EOD primary और failover

Kotak या Angel में से एक को EOD primary और दूसरे को comparison/failover रखें:

1. दोनों `/v1/eod/health` पर `status=ok` और `ready=true` दें।
2. दोनों का `last_date` एक हो।
3. एक ही `(trade_date, symbol)` की rows मिलाकर देखें।
4. दोनों sources को बिना जाँचे एक साथ ingest न करें।

## Security

- API को केवल `127.0.0.1` या exact WireGuard address पर bind करें; public plain HTTP पर token न भेजें।
- Port `8787` केवल consumer के WireGuard peer के लिए खोलें।
- Tokens source-specific हैं; mode-0600 file या secret store में रखें।
- Finalized files का checksum manifest से मिलाएँ।
- Consumer को broker credentials की ज़रूरत नहीं; उसे केवल read-only token दें।
