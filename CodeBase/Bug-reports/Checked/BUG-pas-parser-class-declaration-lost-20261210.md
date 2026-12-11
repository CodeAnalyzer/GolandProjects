# Bug Report: PAS-парсер теряет объявление класса — залипание `inUsesSection` при многострочном `{...}`-комментарии внутри uses (+ три родственных механизма потери класса)

**Дата:** 2026-12-10
**Файл:** `internal/parser/pas/pas_parser.go` (`classDeclRe` — `:25`; гварды комментариев — `:1261-1300`; буфер uses — `:1482-1504`; извлечение класса — `:1570-1594`); проявление — `internal/indexer` (COPY без id → SELECT-back → потеря symbols/привязок)
**Версия CodeBase:** 0.9.6 (build 1749; механизм унаследован с ранних сборок — `classDeclRe` и гварды комментариев не менялись)
**Статус:** Исправлен (build 1753, change `pas-class-decl-extraction-fix`; отчёт `openspec/changes/pas-class-decl-extraction-fix/implementation-report-pas-class-decl-extraction-fix.md`)

## Summary

Парсер PAS в ряде случаев **не извлекает объявление класса** (`pas_classes`) —
молча, без ошибок и предупреждений. Вместе с классом теряются: его поля
(`pas_fields`), символы методов (`symbols`), привязки методов к классу
(`pas_methods.class_id`) и DFM-привязка класса. Первичный механизм (по
которому открыта тема): **многострочный `{...}`-комментарий внутри
interface-uses, на строке закрытия которого стоит `;`** — гвард комментария
проглатывает строку целиком, `;` теряется, `inUsesSection` залипает и съедает
`type` и объявление класса как элементы списка uses. В ходе исследования
обнаружены ещё три механизма той же семьи (потеря объявления класса):
`class//комментарий`, `class abstract(...)` и объявление класса в одной строке
с предшествующим `{...}`-комментарием.

Измеренный масштаб на локальном индексе (полный rebuild 2026-12-08, build
1749, 206 559 файлов): **4 609 методов** с префиксом класса (`TFoo.Bar`) без
привязки и без символа, **267 файлов**. Для сравнения: остальные
42 174 метода с `class_id IS NULL` — корректно проиндексированные
самостоятельные процедуры/функции (`ClassName=""`, символ есть) — это не
дефект. Выборочная проверка 8 из 8 случаев: класс отсутствует в `pas_classes`
целиком, т.е. это пропуск извлечения, а не сбой резолва.

Распределение: 4 487 методов / 258 файлов — сторонние компоненты
(DevExpress, FastReport; доминирует механизм `class abstract`), 122 метода /
9 файлов — код FA (доминирует залипание uses).

Критичность: **MEDIUM** — тихая потеря данных (класс + поля + ~4.6 тыс.
символов методов); на запросы «класс/метод/поле» эти сущности не находятся,
depends-on/owner-связи неполные. Ошибок в прогонах нет — потеря незаметна.

---

## Environment

- CodeBase 0.9.2 (build 1749), PostgreSQL 18 (5435), БД `codebase`
- Рабочее дерево FA `D:\GITHUB\GolandProjects\FA` (206 559 файлов)
- Пробник парсера: `Tests/Temp/pas-class-probe/main.go` (декодирование WIN1251
  → `pasparser.NewParser().ParseContent` → печать classes/methods/fields)
- Фикстуры рядом с отчётом (минимальные воспроизведения, все дают `classes=0`):
  `Bug-reports/UsesCommentRepro.pas`, `Bug-reports/LineCommentAfterClassRepro.pas`,
  `Bug-reports/ClassAbstractRepro.pas`, `Bug-reports/CommentThenClassRepro.pas`
- Контрольный файл (те же структуры без дефектных конструкций):
  `Tests/Temp/pas-class-probe/probe-clean-uses.pas` → `classes=1 fields=16`

Воспроизведение:

```
go run ./Tests/Temp/pas-class-probe Bug-reports/UsesCommentRepro.pas
go run ./Tests/Temp/pas-class-probe "D:\GITHUB\GolandProjects\FA\fa-factoring\Factoring\CLIENT\Factoring\FctPS_PreCalc_F.pas"
```

---

## Findings

### M1. Залипание `inUsesSection` при многострочном `{...}`-комментарии в uses (первичный механизм)

Реальный файл: `fa-factoring/Factoring/CLIENT/Factoring/FctPS_PreCalc_F.pas`
(15 методов без символов). Фрагмент (строки 9-33):

```pascal
 9: uses
17: {  Mask,
18:   Dialogs,}
19:   DealExt{,
20:   Db,
...
27:   FactoringSqlLib};      ← '}' закрывает комментарий, ';' завершает uses
30: type
32: TFctPS_PreCalc_F = class(TDsFormExt, IFctPS_PreCalc_F)
33: pBottomPanel: TPanel;    ← первая ';' после залипания
```

Трассировка по коду:

1. Строка 19 `DealExt{,`: гвард `blockCommentStartRe && !blockCommentEndRe`
   (`pas_parser.go:1293-1296`) ставит `inBraceCommentBlock = true` и делает
   `continue` — **код до `{` (идентификатор `DealExt`) теряется** из
   `InterfaceUses` (побочная потеря, uses-список неполный).
2. Строки 20-26 съедаются гвардом `inBraceCommentBlock` (`:1261-1266`).
3. Строка 27 `FactoringSqlLib};`: гвард видит `blockCommentEndRe`, снимяет
   флаг и делает `continue` — **код после `}` (точка с запятой!) теряется**.
4. `inUsesSection` (`:1482-1504`) остаётся `true`: строки 30 (`type`) и 32
   (объявление класса) попадают в uses-буфер и уходят в `continue` —
   **класс не распознан**.
5. Первая `;` в структурном тексте — строка 33 (первое поле класса) —
   закрывает uses. Дальше парсер уже не в состоянии класса: `inClass` так и
   не поднимается, поля не извлекаются.

Результат пробника: оригинал — `classes=0 methods=15 fields=0`; тот же файл с
очищенным uses — `classes=1 methods=32 fields=16`.

Условие срабатывания: строка, закрывающая многострочный `{...}`-комментарий,
содержит код после `}` (в корпусе — идиома закомментирования хвоста uses:
`Ident{,` … `};`). Корпус: идома `Ident{` в конце строки — 20 файлов FA,
подтверждённое залипание — FctPS_PreCalc_F.pas (остальные закрывают
комментарий без кода после `}`).

### M2. `class//комментарий` — объявление не матчится

Реальный файл: `fa-administrator/SystemMonitoring/CLIENT/SysMon/SMRepStream.pas:9`
(27 методов без символов):

```pascal
TSMReportStream = class//(DsInterfacedObject, IReportStream)
```

`classDeclRe` (`pas_parser.go:25`) после `class` допускает только `(`,
`{...}` или `;`/конец строки; `//` не подходит ни под одну ветку. Проверка
идёт по **сырой** строке (`normalizeTypeDeclarationLine(line)`, `:1571`), а не
по `structuralLine` (`stripInlinePasComments`, `:1302`), где `//`-комментарий
уже вырезан. Корпус: 3 файла.

### M3. Модификатор после `class` (`class abstract` / `sealed` / `helper`)

Реальный файл: `fa-administrator/Components/DevExp/v.16.1.2/ExpressRichEdit Control/Sources/dxRichEdit.Export.OpenXML.WordProcessingMLBaseExporter.pas`
(273 метода без символов — крупнейший одиночный вклад):

```pascal
 81: TdxXmlBasedDocumentModelExporter = class abstract(TdxDocumentModelExporter)
118: TdxWordProcessingMLBaseExporter = class abstract (TdxXmlBasedDocumentModelExporter)
```

`classDeclRe` требует `class` непосредственно перед `(`; модификатор ломает
матч. Пробник: из 4 объявлений файла (строки 77, 81, 105, 118) извлечены 2
(обычные `class(...)`/`class` — строки 77 и 105), оба `class abstract`-класса
(81, 118) потеряны. Корпус: 369 файлов (в основном сторонние компоненты).

### M4. Объявление класса в одной строке с предшествующим `{...}`-комментарием

Реальный файл: `fa-administrator/Lib/LIB/Test/testdsvalues2.pas:272`:

```pascal
  {  Группа G: значения, ... }  TestDsValueFieldParam = class(TDsValuesTestBase)
```

`classDeclRe` заякорен на `^` и применяется к сырой строке — комментарий
перед объявлением не даёт совпасть. Корпус: 1 файл.

---

## Root Cause Analysis

1. **Гварды комментариев глотают строки целиком** (`pas_parser.go:1261-1300`):
   при открытии блочного комментария теряется код до `{`, при закрытии — код
   после `}`. Когда потерянный код — `;`, завершающая uses, — машина состояний
   остаётся в `inUsesSection` и интерпретирует весь последующий текст до
   следующей `;` как элементы uses.
2. **`classDeclRe` слишком строгий** (`pas_parser.go:25`): нет поддержки
   модификаторов `abstract|sealed|helper` после `class`; якорь `^` при
   применении к сырой строке не допускает `{...}`-комментарий перед
   объявлением.
3. **Регекс класса применяется к сырой строке** (`:1571`) вместо
   `structuralLine` (`:1302`, уже очищенного `stripInlinePasComments`) —
   `//`- и `{...}`-комментарии в строке объявления ломают матч (M2, M4).
4. **Тихая потеря**: пропуск объявления класса не логируется, не попадает в
   `errors_count`; единственный след — отсутствующие symbols/привязки.

---

## Impact

- **4 609 методов** (267 файлов) без `class_id` и без символа — не находятся
  через symbols/owner-поиск, не участвуют в depends-on-связях. Из них 4 487 —
  сторонние компоненты, 122 — код FA.
- **Классы и поля тех же файлов не индексированы вовсе** (класс тянет за
  собой свои поля: FctPS_PreCalc_F — 16 полей, SMRepStream — 19; точное число
  классов/полей в масштабе корпуса требует прогона исправленным парсером — в
  БД их нет).
- **Неполные uses-списки** (M1, побочно): идентификатор перед `{` теряется.
- Ошибка «законсервирована»: строка `files` обновляется на walk+save до
  парсинга, повторной попытки до изменения файла нет. В логах чисто.
- Смещение статистики: `pas_methods.class_id IS NULL` (46 783) на ~10%
  состоит из дефектных строк, что мешает диагностики (см. связь с part-3).

---

## Suggested Fix

Один change «устойчивость извлечения классов PAS»:

- **M1**: гварды блочных комментариев не должны глотать код вокруг
  разделителей. Минимум: при закрытии комментария обрабатывать остаток строки
  после `}` (при открытии — префикс до `{`). Проверить взаимодействие с
  порядком гвардов: экстракция `{$I}` и `directiveRe` идут до блочных
  комментариев (`:1277-1296`) — не сломать `pas-inc-include-graph`.
- **M2/M4**: применять `classDeclRe` к `structuralLine` (после
  `stripInlinePasComments`), а не к сырой строке.
- **M3**: расширить `classDeclRe`: после `class|object` разрешить
  `(?:\s+(?:abstract|sealed|helper(?:\s+for\s+[A-Za-z_]\w*)?))?` перед
  скобкой/концом; проверить, что `class helper for TFoo` без скобок тоже
  матчится, а `record`/`object`-ветки не regress'ят.
- **Тесты**: юнит-тесты на 4 фикстуры из `Bug-reports/` (в
  `pas_parser_test.go`), плюс интеграционный тест (индексация фикстуры →
  класс/поля/символы/привязки на месте). Контроль: `probe-clean-uses.pas`
  остаётся `classes=1`.
- **Верификация**: полный rebuild с diff против baseline (образец —
  walk-phase-roundtrip-cleanup): ожидается рост `pas_classes`/`pas_fields`/
  `symbols(method)` и снижение `pas_methods.class_id IS NULL` с 46 783 до
  ~42 174; на незатронутых файлах — нулевой дифф по (file, entity, line).
  Дополнительно: реиндексация контрольных файлов (FctPS_PreCalc_F,
  SMRepStream, testdsvalues2, dxRichEdit-пример) с проверкой символов.

---

## Related

- `Modifications/postgres-tuning-indexing-part-3.md` — ветка 3 (PAS
  SELECT-back), при исследовании которой обнаружено: 4 609 «потерянных»
  методов объясняются не сбоем pending-резолва, а пропуском извлечения
  класса парсером.
- `Tests/Temp/pas-class-probe/main.go` — пробник; `probe-clean-uses.pas` —
  контрольный файл.
- Фикстуры: `Bug-reports/UsesCommentRepro.pas`, `LineCommentAfterClassRepro.pas`,
  `ClassAbstractRepro.pas`, `CommentThenClassRepro.pas`.
- Смежный латентный дефект (вне этого бага): ключ SELECT-back
  `COALESCE(pc.class_name,'')` в `FindPASFieldIDsByUnit`/`FindPASMethodIDsByUnit`
  не совпадает с ключом модели при нерезолвнутом классе — pending-путь
  недостижим; наблюдаемый эффект сегодня ≈ 0 (`cross_file_methods = 0`).
  Field-lookup (`FindPASFieldIDsByUnit`) удалён change'ем
  `pas-select-back-cleanup`; для методов семантика ключа та же.
