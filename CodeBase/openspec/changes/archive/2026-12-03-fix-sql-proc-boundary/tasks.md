# Задачи: fix-sql-proc-boundary

## 1. Юнит-тесты (сначала — фиксация поведения)

- [x] 1.1 В `internal/parser/sql/sql_parser_test.go` добавить тест: «пробельный» терминатор `X_ANYMODE( Proc )` / `__END_PROCEDURE__( Proc )` закрывает процедуру, `line_end` = строка маркера, хвост (`grant execute`) в тело не входит. Проверка: `go test ./internal/parser/sql/ -run <имя> -v` зелёный.
- [x] 1.2 Добавить тест-регрессию поглощения: файл с `create proc First` + `X_ANYMODE( First )` + `create proc Second` (параметры, комментарий-заголовок) + `__END_PROCEDURE__(Second)` → обе процедуры в результате, у Second свои параметры и line_start. Проверка: тест зелёный, до правки парсера — красный (фиксация дефекта).
- [x] 1.3 Добавить тест неявного закрытия: `create proc First` без маркеров + `create proc Second` + `X_ANYMODE(Second)` → обе процедуры, `line_end(First)` = `line_start(Second)` − 1. Проверка: тест зелёный.
- [x] 1.4 Добавить тесты-регрессии существующего поведения: (а) парные `__BEGIN_PROCEDURE__/__END_PROCEDURE__` → закрытие END-маркером, дубликата от последующего `X_ANYMODE(P)` нет; (б) единственная процедура без маркеров → EOF-закрытие (`line_end` = число строк файла). Проверка: тесты зелёные.
- [x] 1.5 Добавить inline-тест (`ParseContent`) с трёхпроцедурной структурой контрольного файла: old-style процедура с «пробельным» `X_ANYMODE( P )`, следующая за ней `create proc` (поглощаемая при старом поведении, с параметрами) и процедура макро-стиля с парой `__BEGIN_PROCEDURE__`/`__END_PROCEDURE__`. Проверка: тест зелёный, 3 процедуры с корректными границами.
- [x] 1.6 Добавить тест-регрессию D3 (`go` — не терминатор): `create proc P` … `go` … код без маркеров (`grant execute`) → `line_end` = EOF, а не строка `go`. Проверка: тест зелёный.
- [x] 1.7 Добавить документирующий тест name-agnostic закрытия: маркер с именем, не совпадающим с текущей процедурой, закрывает её (семантика «первого распознанного маркера» из требования). Проверка: тест зелёный, фиксирует поведение для будущих правок.

## 2. Правка парсера

- [x] 2.1 В `internal/parser/sql/sql_parser.go` расширить `procEndRe` (строка 18) до `\(\s*(<имя>)\s*\)` по решению D1. Проверка: `go build ./...` и тесты группы 1 зелёные.
- [x] 2.2 В ветке `procDeclRe` (строки 1334-1351) реализовать неявное закрытие предыдущей процедуры по D2 с порядком операций из design (flush при старом `currentProc` → закрытие/append → новая процедура; guard `LineEnd == 0`; явный `resetDescriptionWindow` не вызывается — `attachDescription` самозакрывается и защищён match-guard'ом, см. уточнение D2 в design). Проверка: тесты 1.1-1.7 зелёные.
- [x] 2.3 Прогнать весь пакет: `go test ./internal/parser/... ./internal/indexer/...` — отсутствие регресса в смежных тестах (описания процедур, query fragments, include/define).

## 3. Верификация на корпусе

- [x] 3.1 Зафиксировать baseline текущей сборки: `sql_procedures` корпуса (file_id, proc_name, line_start, line_end, body_hash) выгрузкой в `Tests/Temp` (read-only запрос к БД, скрипт в `Tests/Temp`). Проверка: выгрузка снята, число строк зафиксировано.
- [x] 3.2 Пользователь бампает `buildNumber` в `cmd/root.go` (строка 29: `buildNumber = "1738"` → `"1739"`), пересобирает бинарь (`go build`) и выполняет полный ребилд `codebase update --modified=false`. Проверка: `codebase --help` показывает build 1739, прогон завершился без ошибок.
- [x] 3.3 Дифф baseline/after по ключу `(file_id, proc_name)` (D4): удаления недопустимы, добавления = resurrected процедуры, изменения line_end — только сужение диапазонов; отчёт диффа в `Tests/Temp`. Проверка: 0 удалений.
- [x] 3.4 Контрольный файл: `fa-gaap/GAAP/SERVER/RuleDoc/MassDocumentInsert.SQL` → ровно 9 процедур, `Add_Buffer2Document` с параметрами (10 параметров), `Mass_SubcontoResource_Insert` line_end=596. Проверка: SQL-запрос к `sql_procedures` по file_id, результат сверен.

## 4. Ревью и финализация

- [x] 4.1 Пост-реализационное код-ревью диффа реализации (артефакт пост-реализации; не путать с уже существующим пред-реализационным `change-review-fix-sql-proc-boundary.md`): соответствие диффа артефактам change, отсутствие незапланированных правок; отчёт `code-review-fix-sql-proc-boundary.md` в каталоге change. Проверка: отчёт создан, все пункты закрыты (исправлены или обоснованы).
- [x] 4.2 `openspec validate fix-sql-proc-boundary` — без ошибок. Проверка: вывод команды чистый.
- [x] 4.3 Архивация change (`/opsx-archive`, Sync Now) и запись summary в project memory с тегами `sql-parsing`, `openspec-archive`.
