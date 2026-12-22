# Прогресс разбора в CLI (`trc parse`, `rti parse`): спинер + фаза + счётчики в stderr

На больших файлах `codebase trc parse` / `codebase rti parse` между баннером и итогом ничего не печатают 1–2 минуты — выглядит как зависание. В `codebase review` уже есть спинер с счётчиком (`review | file.sql checked=12/59`, stderr, кадр каждые 100 мс), в `init`/`update` — строка прогресса. Предложение: тот же приём для разбора логов — спинер, имя фазы и счётчики (байты файла / события / строки / стадия сохранения), только в интерактивном CLI. Слои не смешиваются: домен (trc/rti/trcsvc/rtisvc) лишь заполняет снимок прогресса, отрисовка живёт в `cmd`, MCP ничего не получает и не платит.

Статус: Реализован в рамках CodeBase\openspec\changes\archive\2026-12-22-cli-parse-progress-spinner.

## Контекст проблемы

**Что видит пользователь сегодня** (`big.trc`, 1.39 ГБ, 1 325 655 событий; домашний ПК, build 1883, T5; рабочий ПК, W2):

| Фаза | Длительность (дом / работа) | На консоли |
|---|---|---|
| подключение к БД, reuse-проверка, advisory-lock | < 0.3 с | — |
| SHA-256 файла (`util.FileHash`, полный проход) | 7–20 с / ~3 с | — |
| заголовок, INSERT сессии | < 0.3 с | — |
| конвейер: decode + serialize + COPY (27 батчей по 50 тыс.) | 60.9 с / 48.8 с | — |
| `syncSequence`, UPDATE сессии | < 0.1 с | — |
| `ANALYZE trc_events` | 2.6 с / 2.0 с | — |
| **итого** | **80.3 с / 54.5 с** | только `TRC file / Total events / Saved session` в конце |

Строки `trc: load phases …` и `trc: ANALYZE …` с build 1884 идут только в журнал команды (change `speedup-session-load`, раздел 8 отчёта реализации) — на консоли не осталось ничего, что показывало бы жизнь процесса. У `rti parse` фазы те же по смыслу: хеш → чтение файла целиком и построчный разбор (`rti.ParseFile` → `parseContent`, `bufio.Scanner`) → `SaveSession` из 6–7 последовательных batch-вставок (`rti_calls`, `rti_params`, `rti_checkpoints`, `rti_blog_blocks`, `rti_blog_tables`, `rti_client_events`; батчи по 5000) → `ANALYZE`. Для XEL дополнительно есть `io.ReadAll` всего файла до разбора (`parseWithCallback`, ветка `FormatXEL`).

**Счётчики, которые фактически есть в коде** (ничего не надо считать отдельно):

- хеш: `util.FileHash` читает файл через `io.Copy` — число прочитанных байтов известно относительно размера файла (точный %);
- TRC, продюсер: байты файла (файл читается только в `parseWithCallback` — достаточно считающего читателя), `pipeline.totalEvents` (декодировано), `phases.batches` (передано батчей);
- TRC, потребитель: батчи и события записаны (после `write(b)` в `loadPipeline.run`);
- RTI: `lineNum` сканера и длина строк (точный % по байтам контента), стадия `SaveSession` (1…7) с известными объёмами (`len(result.Calls)`, `len(result.ClientEvents)`);
- `analyzeAfterLoad` — фаза без счётчика (спинер).

Оценка итогового числа событий для TRC неизвестна до конца разбора, но после первого записанного батча устойчиво оценивается: `fileSize × eventsRead / bytesRead` (средний размер события в файле стабилен). Продюсер обгоняет потребителя не более чем на 3 батча, поэтому проценты монотонны с точностью до ~10 %.

## Решение

1. **Отрисовка** — обобщённый репортер в `cmd/progress.go` по образцу `reviewProgress` (`cmd/review.go:227-292`): горутина с тикером 100 мс, кадры `|`, `/`, `-`, `\` (те же, что у review и индексатора), одна строка в **stderr** через `\r\033[K`, на `stop()` — затирание строки и ожидание горутины (итоговый отчёт печатается в чистую строку). Отличие от review: источник данных — функция-снимок, а не push-callback, чтобы домен не занимался троттлингом.
2. **Условие показа** — только интерактивный CLI: не `--json` (как у review: `trcOutputJSON` / `rtiOutputJSON`) **и** stderr является терминалом (перенаправление в файл/пайп не получает сотни `\r`-кадров в логе). Проверка терминала — без новых зависимостей: `os.Stderr.Stat()` → `mode&os.ModeCharDevice != 0` (Windows: консоль; Unix: tty). `codebase mcp` не затронут: там `ParseOptions.Progress = nil`.
3. **Домен** — лёгкий sink снимка (`ProgressSink`: мьютекс + структура полей; `Update(func(*LoadProgress))`, `Snapshot()`), передаваемый через новое поле `ParseOptions.Progress` в `trcsvc`/`rtisvc`. Nil-sink — нулевые расходы (проверка `if sink != nil` в точках обновления), обновления — на границах батчей/стадий, не на каждом событии. MCP-реестр (`internal/mcp/registry.go:918, 1158`) не меняется.
4. **Вид строки** (ASCII-кадры и разделители — консоль CP866/CP1251 на рабочих ПК не всегда умеет Unicode; имя файла — `filepath.Base`, как в review):

| Фаза | Строка |
|---|---|
| хеш | `trc parse \| big.trc \| hash 612 MB / 1.36 GB (45%)` |
| чтение XEL | `trc parse / big.xel \| read 210 MB / 1.02 GB (20%)` |
| конвейер (до первого записанного батча) | `trc parse - big.trc \| load batch 0 events=0` |
| конвейер | `trc parse \ big.trc \| load batch 14 events=687,000 / ~1,326,000 (52%)` |
| ANALYZE | `trc parse \| big.trc \| analyze trc_events` |
| RTI, разбор | `rti parse / abs_e1.rti \| parse lines=1,204,553 (78%)` |
| RTI, сохранение | `rti parse - abs_e1.rti \| save rti_params (stage 2/7)` |
| RTI, ANALYZE | `rti parse \ abs_e1.rti \| analyze` |

Числа — простым форматированием (`%,d` руками; байты — форматтер вида `humanBytes` из `internal/store/db_schema_session_tables.go:321`, он unexported → перенести в `internal/util` и использовать из обоих мест). Оценка `~` появляется только после первого записанного батча; проценты по **записанным** событиям (узкое место — COPY), а не по прочитанным.

## Затронутые файлы

| Файл | Действие |
|---|---|
| `cmd/progress.go` (новый) | `lineProgress` (тикер/кадры/stop), `stderrIsTerminal()` (seam для тестов — переменная функции), `parseProgressEnabled(outputJSON bool)`, форматтеры строк trc/rti |
| `cmd/trc.go` | `runTRCParse`: sink + репортер при `parseProgressEnabled(trcOutputJSON)`, `ParseOptions{Progress: sink}` |
| `cmd/rti.go` | `runRTIParse`: то же |
| `internal/trc/load_progress.go` (новый) | `LoadProgress`, `ProgressSink`, `EstimatedTotal()` |
| `internal/trc/load_pipeline.go` | обновления sink в `emit` (продюсер: bytes/events decoded) и в `run` после `write` (потребитель: batches/events written); nil-safe |
| `internal/trc/parse_to_db.go` | `ParseFileToDBProgress(ctx, path, name, db, sink)`; `ParseFileToDB` — обёртка с nil; фазы `load`/`analyze`; считающий читатель |
| `internal/trc/parser.go`, `xml_parser.go`, `xel_parser.go` | считающий читатель передаётся как `io.Reader`/`bufio.Reader` (сигнатуры callback-функций не меняются — reader уже параметр) |
| `internal/rti/parser.go` | `ParseFileProgress(path, sink)`; `parseContent` обновляет `Lines`/`BytesRead` каждые 10 000 строк |
| `internal/rti/store.go` | `SaveSessionProgress(..., sink)`: стадия `save <table> (k/7)` перед каждой вставкой |
| `internal/trcsvc/runtime.go`, `types.go` | `ParseOptions.Progress *trc.ProgressSink`; `executeParseDB`: фаза `hash` (`util.FileHashProgress`), reuse-попадание — без прогресса |
| `internal/rtisvc/runtime.go`, `types.go` | то же для RTI |
| `internal/util/hash.go` | `FileHashProgress(path, onRead func(int64))` с шагом 1 МБ; `FileHash` — обёртка |
| `openspec/specs/trc-analysis/trc-parsing/spec.md`, `rti-analysis/rti-parsing/spec.md` | дельты: новые требования «Прогресс разбора в CLI» |
| `README.md` | разделы TRC/RTI: абзац о строке прогресса и условиях её подавления |
| `Tests/TEST_CASES_CLI.md` | кейсы: терминал / `--json` / перенаправленный stderr / MCP |

Схема БД, конфигурация (`codebase.toml`), MCP-контракт, формат JSON-конвертов — не меняются. Новых зависимостей нет.

## План (5 шагов)

### Шаг 1: Репортер и условие показа — `cmd/progress.go`

```go
// lineProgress — одна строка прогресса в stderr: кадр каждые interval,
// содержимое — render(). stop затирает строку и ждёт горутину, поэтому
// итоговый отчёт печатается в чистую строку (семантика reviewProgress).
type lineProgress struct {
	interval time.Duration
	render   func(frame string) string
	stopCh   chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

func startLineProgress(interval time.Duration, render func(frame string) string) *lineProgress {
	p := &lineProgress{interval: interval, render: render, stopCh: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(p.done)
		t := time.NewTicker(interval)
		defer t.Stop()
		frames := []string{"|", "/", "-", "\\"}
		for i := 0; ; i++ {
			select {
			case <-p.stopCh:
				fmt.Fprintf(os.Stderr, "\r\033[K")
				return
			case <-t.C:
				fmt.Fprintf(os.Stderr, "\r\033[K%s", p.render(frames[i%len(frames)]))
			}
		}
	}()
	return p
}

func (p *lineProgress) stop() { p.stopOnce.Do(func() { close(p.stopCh); <-p.done }) }

// stderrStat — seam для тестов (перенаправленный stderr в тесте — не терминал).
var stderrStat = func() (os.FileInfo, error) { return os.Stderr.Stat() }

func stderrIsTerminal() bool {
	fi, err := stderrStat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

func parseProgressEnabled(outputJSON bool) bool { return !outputJSON && stderrIsTerminal() }
```

Тикер 100 мс как у review (у индексатора 250 мс — там строка многословнее и фазы длинные). Строка для TRC собирается из `sink.Snapshot()`:

```go
func trcParseLine(frame, fileName string, s trc.LoadProgress) string {
	name := filepath.Base(fileName)
	switch s.Phase {
	case "hash", "read": // read — XEL до разбора
		return fmt.Sprintf("trc parse %s %s | %s %s / %s (%d%%)", frame, name, s.Phase,
			humanBytes(s.BytesRead), humanBytes(s.FileSize), pct(s.BytesRead, s.FileSize))
	case "analyze":
		return fmt.Sprintf("trc parse %s %s | analyze", frame, name)
	default: // "load"
		if est := s.EstimatedTotal(); est > 0 {
			return fmt.Sprintf("trc parse %s %s | load batch %d events=%s / ~%s (%d%%)", frame, name,
				s.BatchesWritten, thousands(s.EventsWritten), thousands(est), pct(int64(s.EventsWritten), int64(est)))
		}
		return fmt.Sprintf("trc parse %s %s | load batch %d events=%s", frame, name, s.BatchesWritten, thousands(s.EventsWritten))
	}
}
```

(`~` — признак оценки; ASCII, чтобы строка не зависела от кодировки консоли.)

### Шаг 2: Sink прогресса в домене TRC — `internal/trc/load_progress.go`

```go
// LoadProgress — снимок хода загрузки для CLI-прогресса; заполняется на
// границах батчей (не на каждом событии). Phase: hash | read | load | analyze.
type LoadProgress struct {
	Phase          string
	FileSize       int64
	BytesRead      int64 // хеш: прочитано хешером; load: прочитано продюсером
	EventsDecoded  int   // продюсер
	EventsWritten  int   // потребитель
	BatchesWritten int
}

// EstimatedTotal — оценка общего числа событий по среднему размеру события
// (fileSize × decoded / read); 0, пока нет данных. Продюсер обгоняет
// потребителя ≤ 3 батчей, оценка монотонна с точностью ~10 %.
func (p LoadProgress) EstimatedTotal() int {
	if p.BytesRead <= 0 || p.EventsDecoded <= 0 || p.FileSize <= 0 {
		return 0
	}
	return int(float64(p.FileSize) * float64(p.EventsDecoded) / float64(p.BytesRead))
}

// ProgressSink — потокобезопасный накопитель; nil-safe: все методы работают с nil.
type ProgressSink struct {
	mu sync.Mutex
	p  LoadProgress
}

func (s *ProgressSink) Update(f func(p *LoadProgress)) {
	if s == nil {
		return
	}
	s.mu.Lock()
	f(&s.p)
	s.mu.Unlock()
}
func (s *ProgressSink) Snapshot() LoadProgress { /* nil → zero value */ }
```

Точки обновления:

- `util.FileHashProgress` — `sink.Update(func(p) { p.Phase, p.FileSize, p.BytesRead = "hash", size, read })` на каждый 1 МБ (1 400 вызовов на `big.trc`, копейки).
- `parseWithCallback`: файл оборачивается `&countingReader{r: f}` (бинарный — в `bufio.NewReader`, XML — как `io.Reader`, XEL — `io.ReadAll`); XEL до разбора — фаза `read` (байты/размер), затем `load`.
- `loadPipeline.emit`: `p.sink.Update(func(s) { s.Phase = "load"; s.BytesRead = cr.n; s.EventsDecoded = p.totalEvents })` — на батч.
- `loadPipeline.run`: после успешного `write(b)` — `s.EventsWritten += len(b); s.BatchesWritten++`.
- `analyzeAfterLoad`: `Phase = "analyze"` (через параметр или перед вызовом в `ParseFileToDBProgress`).

В конвейере обновления происходят из двух горутин (продюсер/потребитель) — поэтому мьютекс, а не «продюсер пишет, потребитель читает».

### Шаг 3: RTI — `rtisvc.ParseOptions.Progress`, фазы parse/save/analyze

- `rti.ParseFileProgress(path, sink)`: `os.Stat` → `FileSize`; в `parseContent` каждые 10 000 строк — `Lines = lineNum; BytesRead = consumed` (`consumed += len(line)+1`), `Phase = "parse"`; процент — `BytesRead/len(content)`.
- `rti.SaveSessionProgress(ctx, db, result, filePath, sessionName, sink)`: перед каждой из вставок — `Phase = "save"; SaveStage = "rti_calls"; SaveStageIndex/Total = k/7; SaveRows = len(...)`; строка `rti parse | name | save rti_params (stage 2/7) rows=31,204`.
- Хеш reuse-проверки (`executeParseDB`) — общая с TRC фаза `hash` через `util.FileHashProgress`; reuse-попадание завершает прогресс сразу.

### Шаг 4: CLI-обвязка, спеки, документация

`cmd/trc.go`, `runTRCParse`:

```go
	var sink *trc.ProgressSink
	var prog *lineProgress
	if parseProgressEnabled(trcOutputJSON) {
		sink = &trc.ProgressSink{}
		prog = startLineProgress(100*time.Millisecond, func(frame string) string {
			return trcParseLine(frame, args[0], sink.Snapshot())
		})
		defer prog.stop() // страховка на панике; обычный путь — явный stop ниже
	}
	result, err := trcsvc.ExecuteParse(ctx, db, args[0], trcsvc.ParseOptions{Name: trcSessionName, Progress: sink})
	if prog != nil {
		prog.stop() // строка затёрта до итога или сообщения ошибки; stop идемпотентен
	}
	if err != nil {
		return err
	}
```

Явный `prog.stop()` сразу после `ExecuteParse` — до печати итога или возврата ошибки (как `progress.stop()` в `executeReviewSingle`, `cmd/review.go:87-89`); без него первая строка итога напечаталась бы в хвост кадра спинера. `stop` идемпотентен (`sync.Once`), поэтому `defer` остаётся страховкой на панике.

Дельты спек (оба — `## ADDED Requirements`):

- `trc-analysis/trc-parsing` — «Прогресс загрузки в CLI»: без `--json` и при stderr-терминале команда `trc parse` SHALL выводить в stderr одну обновляемую строку с текущей фазой (`hash`, `read` для XEL, `load`, `analyze`) и счётчиками: прочитано байтов / размер файла; записано батчей и событий с оценкой общего числа (`~`) после первого батча; по завершении (успех или ошибка) строка MUST быть затёрта, итоговый вывод — в чистую строку; при `--json` и при перенаправленном stderr прогресс MUST NOT выводиться; MCP-инструмент `codebase_trc_parse` — без изменений. Сценарии: «Интерактивный запуск показывает фазы и счётчики», «`--json` не загрязняется», «Перенаправленный stderr чист», «MCP не затронут».
- `rti-analysis/rti-parsing` — «Прогресс разбора и сохранения в CLI»: фазы `hash`, `parse` (строки, % по байтам), `save` (таблица, стадия k/7), `analyze`; те же правила подавления.

README — абзац в разделах TRC/RTI про строку прогресса (что означает `~`, почему проценты по записанным событиям, когда строка не показывается).

### Шаг 5: Тесты

- `cmd/progress_test.go`: `trcParseLine`/`rtiParseLine` для фиксированных снимков (все фазы, нет оценки до первого батча, деление на ноль); `parseProgressEnabled` при `stderrStat`-заглушке «char device»/«pipe»; `lineProgress.stop` идемпотентен и ждёт горутину (как `progress_reporter_test.go` у индексатора: ловим кадры через подмену `os.Stderr`).
- `internal/trc/load_progress_test.go`: `EstimatedTotal` (нулевые поля, монотонность); конвейер на синтетическом трейсе (`load_pipeline_test.go` helpers): после `run` снимок `EventsWritten == totalEvents`, `BatchesWritten == фазам batches`, `EventsDecoded >= EventsWritten`.
- `internal/rti`: `ParseFileProgress` на фикстуре — `Lines` равно числу строк, `BytesRead/len(content)` в (0, 1], фаза `parse`; `SaveSessionProgress` — stage total = 7 (integration).
- `internal/util`: `FileHashProgress` даёт тот же хеш, что `FileHash`, и последний отчёт `read == size`.
- E2E: `big.trc` в терминале — строка живёт от старта хеша до ANALYZE, затем чистый итог; `--json > out.json 2> err.txt` — `err.txt` пуст; `2> log.txt` — в файле нет `\r`; MCP `codebase_trc_parse` — ответ без изменений.

## Сознательно не входит

- **ETA / скорость (МБ/с)** — оценка по среднему размеру события после первого батча даёт ±10 %, но на HDD скорость чтения непостоянна (T3: 35 → 98 МБ/с); строка с «осталось ≈40 с», которая прыгает, хуже, чем её нет. Кандидат-последователь, если попросят.
- **Полоса `[#####     ]`** — спинер + проценты совпадают с review и не зависят от ширины консоли; длина строки ограничена (имя файла при > 60 символах усекается слева `…`).
- **Прогресс через MCP (`notifications/progress`)** — у транспорта нет уведомлений (stdio JSON-RPC, ответ один); отдельное изменение, если клиентам понадобится.
- **`trc delete` / `trc prune` / `rti delete` / `rti prune`** — та же механика, фаза без счётчика (`trc delete | session 12 | delete trc_events`), ~20 строк после шага 1: удаление большой сессии идёт 253 с и выглядит так же «зависшим». Оформить следующим change или включить сюда отдельной задачей — по решению ревью.
- **Перевод `review`/индексатора на `lineProgress`** — у них другая семантика (push-callback; у индексатора — фиксация фаз отдельными строками в stdout), рефакторинг ради общности отложен.
- **`dsinfo parse`** — 14 МБ CSV разбирается за секунды; добавить при жалобах.

## Проверка

1. `go build ./...`; `go vet ./...` — чисто; `gofmt`.
2. `go test ./cmd/ ./internal/trc/ ./internal/rti/ ./internal/util/ -count=1`; `go test -tags integration ./internal/trc/ ./internal/rti/ -count=1` — PASS.
3. E2E в консоли Windows (cp866) и в перенаправлении: `codebase trc parse big.trc` — кадры без «кракозябр» (ASCII), итог в чистой строке; `codebase trc parse big.trc --json > r.json 2> e.txt` — `e.txt` пуст, `r.json` — валидный конверт; `codebase trc parse big.trc 2> log.txt` — в `log.txt` нет `\r`.
4. Замер накладных расходов: `big.trc` с репортером и с перенаправленным stderr (без репортера) — длительность конвейера в журнале (`trc: load phases …`) в пределах ±2 %.
5. MCP: `codebase_trc_parse` / `codebase_rti_parse` — тот же контракт ответа, в журнале — та же строка фаз.
6. После оформления change — `openspec validate <change> --strict`.

## Откат

Полностью аддитивно: одно новое поле в `ParseOptions` (nil по умолчанию), sink с nil-safe методами, новый файл `cmd/progress.go`, две обёртки `*Progress` с прежними сигнатурами. Удаление вызова репортера из `runTRCParse`/`runRTIParse` возвращает текущее поведение без правок домена.

## Риски

- **Две горутины пишут sink** — мьютекс; обновления на границах батчей (27 + 27 на `big.trc`), хеш — 1 400 вызовов за 3–20 с: накладные расходы ниже погрешности замера (проверка 4).
- **`\033[K` в консоли Windows** — уже используется review и индексатором (Windows 10+ включает VT-обработку для консоли); в перенаправленном выводе кадры не пишутся вовсе (условие из п. 2).
- **`ModeCharDevice`** — на Windows `NUL` тоже char device: кадры уходят в `NUL`, безвредно; ложных «терминалов» с видимым мусором нет.
- **Оценка `~` далека от истины** (смешанные события очень разного размера, XML с длинным TextData) — проценты могут «замирать» или двигаться рывками; оценка помечена `~` и не влияет на счётчики `batch`/`events`, которые точны.
- **Взаимодействие с журналом команды** — диагностические строки с build 1884 идут только в файл (`util.Diag`), поэтому на консоли строка прогресса не пересекается с `trc: load phases …`; ошибочные сообщения indexer/systemsvc в stderr на parse не появляются.

## Ожидаемый результат

| Сценарий | Было | Стало |
|---|---|---|
| `codebase trc parse big.trc` в консоли | 54–80 с тишины, затем итог | `trc parse \ big.trc \| load batch 14 events=687,000 / ~1,326,000 (52%)`, в конце чистые `TRC file / Total events / Saved session` |
| первые секунды (хеш) | тишина | `trc parse \| big.trc \| hash 612 MB / 1.36 GB (45%)` |
| `codebase rti parse abs.rti` | тишина до конца | `parse lines=… (%)` → `save rti_params (stage 2/7)` → `analyze` |
| `--json` | чистый конверт | без изменений (прогресс подавлен) |
| stderr в файл/пайп | пусто | без изменений (прогресс подавлен) |
| MCP `codebase_trc_parse` / `codebase_rti_parse` | JSON-ответ | без изменений |
| длительность разбора | — | в пределах ±2 % |
