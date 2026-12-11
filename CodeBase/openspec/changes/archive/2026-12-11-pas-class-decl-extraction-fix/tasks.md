## 1. Гварды многострочных комментариев (M1)

- [x] 1.1 В гварде закрытия `{...}` (`inBraceCommentBlock`) обрабатывать хвост после `}` через основной конвейер строки (пересчёт `rawTrimmed`, без `continue` при непустом хвосте); верификация — юнит-тест с содержимым `Bug-reports/UsesCommentRepro.pas` инлайн в `pas_parser_test.go` (стиль существующих тестов): uses содержит `DealExt`, класс извлечён.
- [x] 1.2 В гварде открытия `{` обрабатывать префикс до `{` через основной конвейер (блок открывается в обоих случаях); верификация — юнит-тест со строками тела класса с отступом `    end; {comment` и `    FValue: Integer; {comment`: класс закрывается на своём `end`, поле извлечено.
- [x] 1.3 Симметрично обработать префикс/хвост для `(*...*)` (`inParenCommentBlock`); верификация — юнит-тест со строками `code (*comment` и `comment*) code;`.
- [x] 1.4 Обеспечить извлечение `{$I}`/`{$INCLUDE}` из хвоста после `}`; верификация — юнит-тест: директива в хвосте попадает в `Includes`.
- [x] 1.5 Добавить юнит-тесты на SQL-фрагменты и присваивания в строках с комментариями: `SQL.Text := 'select ...'; {comment`, `x := 1; {comment` и хвост `} SQL.Text := 'select ...';`; верификация — `query_fragments` не потерян и не продублирован (митигация риска подмены `line` посреди итерации).
- [x] 1.6 Добавить тест на хвост, открывающий новый комментарий: в строке `Dialogs}; {next` хвост `;` закрывает uses, новый блок открывается и корректно закрывается следующей строкой; верификация — uses распознан (`SysUtils`), класс после uses извлечён.
- [x] 1.7 Защитить обработку префикса/хвоста от незакрытых строковых литералов (нечётное число кавычек — не обрабатывать, как до правки); верификация — юнит-тест на многострочную константу с `{` внутри литерала: следующий за ней класс извлекается.
- [x] 1.8 Локальные типы внутри метода: регистрировать класс, не меняя состояние класса (иначе локальный record ломает поток метода); верификация — юнит-тест на record внутри метода: методы внешнего класса после функции сохраняются.

## 2. Извлечение объявлений классов (M2/M3/M4)

- [x] 2.1 Применять `classDeclRe`/`classParentRe` к `structuralLine` (после `stripInlinePasComments`, с `normalizeTypeDeclarationLine` поверх); верификация — юнит-тесты с содержимым `Bug-reports/LineCommentAfterClassRepro.pas` и `Bug-reports/CommentThenClassRepro.pas` инлайн: `classes=1`.
- [x] 2.2 Расширить `classDeclRe`: модификаторы `abstract`, `sealed`, `helper [(Base)] [for Ident]` после `class`; верификация — юнит-тест с содержимым `Bug-reports/ClassAbstractRepro.pas` инлайн (`classes=1`) и на `class helper for TFoo` без скобок (`classes=1`).
- [x] 2.3 Расширить `classParentRe`: parent извлекается для модифицированных объявлений, для `class helper(TBaseHelper) for TFoo` parent = `TBaseHelper`; верификация — юнит-тест проверяет `ParentClass` для `class abstract(TBase)`, `class sealed(TBase)` и `class helper(TBaseHelper) for TFoo`.
- [x] 2.4 Негативные/инвариантные тесты: `TClassRef = class of TObject;` не извлекается; forward `TFoo = class;` извлекается с пустым parent; `packed record` не меняет текущее поведение; модификаторы `abstract|sealed|helper` не матчатся после `object`/`record`; `TFoo = object(TBar)` и `TFoo = record` не регрессируют (ветки parent/single-line); верификация — `go test ./internal/parser/pas/...`.

## 3. Регрессия парсера и интеграция

- [x] 3.1 Прогнать `go test ./internal/parser/pas/...` и `go build ./...`; верификация — оба зелёные, ожидания существующих тестов не менялись.
- [x] 3.2 Добавить интеграционный тест в `internal/indexer` (build tag `integration`, harness `newPasFieldsTestIndexer` по образцу `indexer_pas_fields_integration_test.go`) на инлайн-фикстуре с uses-комментарием, классом, полем и методом с реализацией; верификация — класс в `pas_classes`, поле в `pas_fields` с привязкой, `pas_methods.class_id` заполнен, символ метода в `symbols`; команда `go test -tags integration ./internal/indexer/...` зелёная.
- [x] 3.3 Прогнать пробник `Tests/Temp/pas-class-probe` на реальных файлах; верификация — FctPS_PreCalc_F `classes=1 methods=32 fields=16`, SMRepStream `classes=1`, testdsvalues2 `classes=13` (+`TestDsValueFieldParam`), dxRichEdit `classes=4` с parent у abstract-классов.

## 4. Верификация на корпусе FA

- [x] 4.1 Зафиксировать baseline текущего индекса (номер сборки, `pas_classes`, `pas_fields`, `pas_methods`, `symbols`, `pas_methods.class_id IS NULL`, ошибки) и метрику `class abstract|sealed` по единому регексу `=\s*class\s+(abstract|sealed)\b` в `Tests/Temp`; верификация — файл baseline сохранён, сборка совпадает с целевой, метрики воспроизводятся командами из baseline-файла.
- [x] 4.2 Пересобрать бинарь и выполнить полный rebuild корпуса; верификация — прогон завершён, `errors=0`.
- [x] 4.3 Сравнить after с baseline диффом по (file, entity_type, line, name); верификация — дефектный срез `class_id IS NULL AND отсутствует method-символ` (исходные 4 609) снизился не менее чем на ~90 %, каждый остаточный метод классифицирован (file, method, причина: record helper / include-класс / иной латентный кейс), рост только в classes/fields/symbols, на незатронутых файлах нулевой дифф, изменения uses только в M1-файлах.
- [x] 4.4 Проверить контрольные файлы финальным бинарником и `probe-clean-uses.pas` (`classes=1`); верификация — результаты совпадают с п. 3.3.
- [x] 4.5 Перевести статус `Bug-reports/BUG-pas-parser-class-declaration-lost-20261210.md` в «исправлен» и оформить `implementation-report-pas-class-decl-extraction-fix.md` в каталоге change; верификация — отчёт содержит дифф-сводку и выводы по критериям приёмки.

## 5. Финализация

- [x] 5.1 Обновить `buildNumber` в `cmd/root.go` и пересобрать `CodeBase.exe`; правки go-файлов — только через Edit (не PowerShell `Set-Content`/`Out-File`: порча кириллических комментариев); верификация — `go build ./...` зелёный, BOM отсутствует, версия в выводе совпадает с новым номером.
- [x] 5.2 Прогнать `openspec validate pas-class-decl-extraction-fix`; верификация — результат `valid`.
