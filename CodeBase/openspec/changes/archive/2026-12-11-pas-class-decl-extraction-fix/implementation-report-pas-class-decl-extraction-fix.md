# Implementation report: pas-class-decl-extraction-fix

**Дата:** 2026-12-11
**Build:** 1753 (финальная сборка change)
**Статус:** реализовано и принято на корпусе (полный rebuild 2026-12-11, errors=0)

## Что сделано

**M1 — гварды многострочных комментариев (`internal/parser/pas/pas_parser.go`):**
- При закрытии `{...}`/`(*...*)` хвост после разделителя (`}`, `*)`) прогоняется через основной конвейер строки с сохранением исходного отступа; при открытии обрабатывается префикс до разделителя. Код в строках вида `Ident{,`, `Ident};`, `end; {comment`, `comment} FOther: string;` больше не выбрасывается.
- Include-директива `{$I}`/`{$INCLUDE}` в хвосте после `}` извлекается (раньше хвост выбрасывался целиком).
- Защита от ложного открытия `{` в строковом литерале: префикс/хвост с нечётным числом кавычек (незакрытый литерал) не обрабатывается — иначе незакрытый литерал «залипал» pending-состоянием константы (кейс многострочной константы с `{` внутри литерала, найден при реализации).

**M2/M4 — `classDeclRe`/`classParentRe` применяются к `structuralLine`:**
- `normalizeTypeDeclarationLine(structuralLine)` вместо сырой строки: `stripInlinePasComments` вычищает `//`- и `{...}`-комментарии в строке объявления. Устранены `class//comment` и `{comment} TFoo = class(...)`.

**M3 — модификаторы после `class`:**
- `classDeclRe`: `class(?:\s+(?:abstract|sealed|helper(?:\s*\([^)]*\))?(?:\s+for\s+[A-Za-z_][A-Za-z0-9_]*)?))?|object|record`; ветки `object`/`record` сохранены.
- `classParentRe`: модификатор допускается перед `(`, parent извлекается для `class abstract(TBase)`/`class sealed(TBase)`; для `class helper(TBaseHelper) for TFoo` parent = `TBaseHelper`, для `class helper for TFoo` без скобок parent пуст.

**Локальные типы внутри метода:**
- Класс/record, объявленный внутри тела метода или локальной секции `type`, регистрируется в `result.Classes`, но не меняет `inClass`/`currentClass` — иначе локальный record (например, `TStackItemRec = record //комментарий`) открывал состояние класса внутри метода и приводил к потере ~20 методов внешнего класса (найдено при реализации).

**Тесты (10 unit + 1 integration, все зелёные):**
- `internal/parser/pas/pas_parser_test.go` — фикстуры M1–M4 (`classes=1`), `(*...*)`-симметрия, include в хвосте, SQL-фрагменты/присваивания в строках с комментариями, хвост с новым открытым комментарием, инварианты (`class of` не извлекается, forward `class;`, `packed record`, модификаторы не матчатся после `object`/`record`), защита незакрытого литерала, локальный record внутри метода.
- `internal/indexer/indexer_pas_class_decl_integration_test.go` (build tag `integration`) — индексация фикстуры с uses-комментарием: класс в `pas_classes`, поле с привязкой, `pas_methods.class_id` заполнен, символ метода в `symbols`.

## Приёмка на корпусе

Прогон: `codebase update --modified=false -j 12`, build 1753, локальный ПК, 206 559 файлов, errors=0 (логи — `Tests/Temp/pas-class-decl-rebuild-1753.out.log`/`.err.log`). Baseline — build 1751 (полный rebuild 2026-12-10), счётчики зафиксированы в `Tests/Temp/pas-class-decl-baseline.txt`, after — `Tests/Temp/pas-class-decl-after-1753.txt`.

### Дифф индекса

| Показатель | Baseline (1751) | After (1753) | Δ |
|---|---:|---:|---:|
| `pas_classes` | 60 889 | 65 359 | +4 470 |
| `pas_fields` | 353 061 | 357 356 | +4 295 |
| `pas_methods` | 979 841 | 1 040 908 | +61 067 |
| `symbols` | 5 836 481 | 5 906 341 | +69 860 |
| `pas_methods.class_id IS NULL` (всего) | 46 783 | 45 661 | −1 122 |
| без привязки и без символа (дефектные) | **4 609** | **286** | **−4 323 (−93.8 %)** |
| файлов с дефектными методами | 267 | 23 | −244 |
| errors | 0 | 0 | = |

Рост `pas_methods`/`symbols` — восстановление ранее потерянных методов (классы-обёртки извлекаются, методы больше не «залипают» в состоянии класса) и глобальных функций, которые раньше парсились как объявления методов незакрытых классов. Дублирований по (class, method, line) нет.

Декомпозиция общего `class_id IS NULL` (46 783 → 45 661, −1 122):
- с символом, без привязки: 42 174 → 45 375 (**+3 201**) — новые глобальные функции из восстановленных файлов (символ есть, привязки нет — это не дефект);
- без привязки и без символа (дефектные): 4 609 → 286 (**−4 323**);
- итого: −4 323 + 3 201 = **−1 122**.

Точное сопоставление old-дефектных методов (собраны old-парсером, ключ file/method/line) с after-БД (`Tests/Temp/pas-class-decl-decompose`): из 4 831 записи **4 605 привязались**, **0 получили символ, оставшись без привязки**, **226 остались без привязки и без символа**, missing=0. Остаток DB 286 = 226 old-дефектных + 60 новых unbound-без-символа (методы, извлечённые только новым парсером; в основном `rsa.pas`/`RSA.PAS` — 56). Расхождение 4 831 vs 4 609 объясняется методами, которые old-парсер извлекает, но которые не попали в DB-срез дефектных (декларации/дубликаты); на критерий это не влияет.

### Остаток 286 методов (23 файла)

| Категория | Методов | Файлы | Комментарий |
|---|---:|---|---|
| `record helper for` | 152 | dxTypeHelpers, DSTypeHelpers | Non-Goal: поддержан только `class helper` |
| Класс `TRSA` не извлекается | 56 | rsa.pas, RSA.PAS | Существующий дефект; методы теперь извлекаются как qualified |
| `{$IFDEF}` в квалификаторе метода | 26 | frxUnicodeUtils | Директивы в имени метода — отдельный механизм |
| `packed record` | 18 | dxZIPUtils/DSZIPUtils, dxSpreadSheetFormatODSHelpers/Binary (+DS) | Non-Goal |
| Перенос объявления класса | 10 | dxRichEdit.DocumentModel.TableFormatting (+DS) | `TName =` / `class(...)` на разных строках |
| Вложенный класс с qualified-методами | 4 | dxRichEdit.DocumentModel.PieceTable (+DS) | `TOuter.TInner.Foo` приписывается внешнему классу |
| Иные latent-кейсы | 20 | dxRichEdit.Utils.Types (+DS), cxOI/DSOI, FloatingObject, TabFormatting | Класс-методы `class function` и пр. |

### Сравнение старого и нового парсера (11 023 PAS-файла корпуса — полное покрытие)

Пробник `Tests/Temp/pas-parser-compare` (старый парсер — `HEAD`, новый — рабочее дерево; полное каноническое JSON-сравнение результата, включая Units/Fields/Methods/SQLFragments/Includes). Список файлов — `rg --files --no-ignore --iglob "*.pas"` (11 023, совпадает со stats PASFiles; первичный список 10 496 был неполным из-за `.gitignore`).
- `ok=10393` — файлов без изменений результата (нулевой дифф по всем сущностям).
- `diff=630` — файлов с изменениями; суммы дельт по этим файлам **точно совпадают** с DB-дельтами: classes +4 470, methods +61 067, fields +4 295.
- «Потеря» классов — 6 записей (6 файлов), все ложные: `TLangRec` (record внутри `TdxLanguageID`), `TCultureUpdater` (внутри `TdxFieldFormatter`), `TdxHistoryNotificationsAccessor` (внутри `TdxBookmarkBase`) ×2 клона (DevExp/DiaSpring). Ранее вложенные типы извлекались как отдельные классы только потому, что внешний класс терялся.
- Отрицательный дифф по `methods`/`fields` — 6 файлов, все — устранение ложных сущностей: `pngimage7.pas` ×3 (поле `packed record`, приписанное предыдущему классу; методы 178→260), `cxComponentCollectionEditor.pas` ×2 (локальная переменная `Obj` как «поле» незакрытого класса), `frxBiffConverter.pas` (глобальная функция как «метод» незакрытого класса).

### Spot-проверки (финальный бинарник, rebuild 1753)

`Tests/Temp/pas-class-decl-spot-1753.txt` — все проверки OK:
- FctPS_PreCalc_F: класс `TFctPS_PreCalc_F`, поля 16/16 с привязкой, методы ≥32 с привязкой.
- SMRepStream: класс `TSMReportStream`, символ метода `SaveGroupData`.
- testdsvalues2: класс `TestDsValueFieldParam`.
- dxRichEdit WordProcessingML: 4 класса, parent `TdxXmlBasedDocumentModelExporter` у abstract-класса.
- Фикстуры `Bug-reports/*Repro.pas` и `probe-clean-uses.pas` — `classes=1`.

## Найдено и исправлено в ходе реализации

1. **Регресс D1 (незакрытый строковый литерал).** Обработка префикса/хвоста для кейса «`{` внутри литерала + незавершённое выражение» (многострочная константа в `dstelemetria.pas`) приводила к «залипанию» pending-состояния и потере класса `TTelemetriaEvent` (старый парсер его извлекал). Исправление: префикс/хвост с нечётным числом кавычек не обрабатывается. Тест: `TestParseContent_BraceInsideStringLiteralDoesNotLoseClass`.
2. **Локальный тип внутри метода.** `TStackItemRec = record //комментарий` внутри функции после перехода на `structuralLine` начал извлекаться и открыл состояние класса внутри метода — терялись ~20 методов `TDsRegExpr`. Исправление: класс внутри метода регистрируется без изменения состояния класса. Тест: `TestParseContent_LocalTypeInsideMethodKeepsMethods`.
3. **F5-кейс `comment} end; {next`.** Обработка префикса в гварде открытия покрывает его (код до нового `{` обрабатывается); Non-Goal сужен до квирка `{a} {b`. Тест: `TestParseContent_CommentTailOpensNextComment`. Артефакты (design/tasks) обновлены, отчёт ревью артефактов дополнен.

## Наблюдения (вне скоупа, кандидаты-последователи)

- Остаток 286 дефектных методов: `record helper` (152, Non-Goal), класс `TRSA` (56, latent), `{$IFDEF}` в квалификаторе (26), `packed record` (18), переносы объявлений (10), вложенные классы (4), иное (20).
- Коллизии имён локальных типов (проверка C3): дубликаты `(unit_id, class_name)` — 9 082 групп (cnt=2 — 8 423, cnt=3 — 62, cnt=4 — 597), `(file_id, class_name)` — столько же. Это свойство данных (одинаковые имена в разных файлах unit), а не эффект регистрации локальных типов: `TStackItemRec` встречается 2 раза в двух клонах файла, по одной записи на unit, дублей в пределах unit не создаёт. Аномалий от локальных типов не выявлено (`Tests/Temp/pas-class-decl-duplicates-1753.txt`).
- Квирк `{a} {b` (закрытый и новый открытый комментарий в одной строке) остаётся; ложное открытие `{` в строковом литерале не чинится (Non-Goal), но D1 его не усугубляет.
- `packed record` по-прежнему не матчится `classDeclRe` (сохранено текущее поведение).
- Вложенные классы с qualified-методами (`TOuter.TInner.Foo`) приписываются внешнему классу с именем метода = имя вложенного класса — отдельный механизм, не затронут.

## Файлы

- Код: `internal/parser/pas/pas_parser.go` (гварды, `classDeclRe`/`classParentRe`, structuralLine, локальные типы), `cmd/root.go` (buildNumber 1753).
- Тесты: `internal/parser/pas/pas_parser_test.go`, `internal/indexer/indexer_pas_class_decl_integration_test.go`.
- Приёмка: `Tests/Temp/pas-class-decl-baseline.txt`, `Tests/Temp/pas-class-decl-after-1753.txt`, `Tests/Temp/pas-class-decl-after-1753-detail.txt`, `Tests/Temp/pas-class-decl-rebuild-1753.out.log`, `Tests/Temp/pas-class-decl-spot-1753.txt`, `Tests/Temp/pas-parser-compare/` (пробник сравнения, `all-pas-diff.txt`).
- Документация: `Bug-reports/BUG-pas-parser-class-declaration-lost-20261210.md` (статус «Исправлен»), `design.md`/`tasks.md` change (уточнения по найденным в реализации кейсам).
