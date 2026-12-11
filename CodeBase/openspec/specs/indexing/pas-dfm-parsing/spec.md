# PAS/DFM Parsing

## Purpose

Парсинг Pascal-файлов (.pas) и Delphi Form-файлов (.dfm): извлечение units, classes, methods, fields, forms, components, captions, SQL-фрагментов и прямых ссылок между PAS-классами и DFM-формами.

## Requirements

### Requirement: Извлечение Pascal units и classes

Система SHALL извлекать из PAS-файлов определения units, классов (с указанием parent class), методов (с signature и visibility) и полей классов. Извлечение SHALL быть устойчивым к многострочным `{...}`- и `(*...*)`-комментариям: код в строке открытия комментария (до разделителя) и в строке закрытия (после разделителя) не теряется. Извлечение SHALL распознавать объявления с модификаторами `abstract`, `sealed`, `helper` (включая `helper ... for ...`) после ключевого слова `class`, а также объявления, сопровождённые `//`- или `{...}`-комментарием в той же строке.

#### Scenario: Класс с методами

- **GIVEN** PAS-файл с `unit MyUnit; type TMyForm = class(TForm) procedure Execute; function GetData: string; end;`
- **WHEN** выполняется индексация файла
- **THEN** unit `MyUnit` сохранён в `pas_units`
- **AND** класс `TMyForm` сохранён в `pas_classes` с parent class `TForm`
- **AND** методы `Execute` и `GetData` сохранены в `pas_methods` с указанием visibility

#### Scenario: Многострочный комментарий внутри uses

- **GIVEN** PAS-файл, в interface-секции uses содержит строки `DealExt{,` (открытие многострочного `{...}`-комментария в конце строки) и `FactoringSqlLib};` (закрытие комментария и завершение uses)
- **WHEN** выполняется индексация файла
- **THEN** unit сохранён, а его uses-список содержит `DealExt`
- **AND** объявление класса, следующее за uses, сохранено в `pas_classes`
- **AND** поля этого класса сохранены в `pas_fields`

#### Scenario: Код в строках открытия и закрытия комментария

- **GIVEN** объявление класса, в теле которого строка с отступом `    FValue: Integer; {comment` открывает многострочный комментарий, а строка `    comment} FOther: string;` закрывает его
- **WHEN** выполняется индексация файла
- **THEN** поле `FValue` сохранено в `pas_fields`
- **AND** поле `FOther` сохранено в `pas_fields`

#### Scenario: Комментарий в строке объявления класса

- **GIVEN** объявление `TSMReportStream = class//(DsInterfacedObject, IReportStream)`
- **WHEN** выполняется индексация файла
- **THEN** класс `TSMReportStream` сохранён в `pas_classes` с пустым parent class

#### Scenario: Модификатор class abstract

- **GIVEN** объявление `TFoo = class abstract(TBase)`
- **WHEN** выполняется индексация файла
- **THEN** класс `TFoo` сохранён в `pas_classes` с parent class `TBase`

#### Scenario: Модификатор class helper

- **GIVEN** объявление `TFooHelper = class helper(TBaseHelper) for TFoo`
- **WHEN** выполняется индексация файла
- **THEN** класс `TFooHelper` сохранён в `pas_classes` с parent class `TBaseHelper`

#### Scenario: Комментарий перед объявлением класса

- **GIVEN** строка `{  Группа G: значения }  TestDsValueFieldParam = class(TDsValuesTestBase)`
- **WHEN** выполняется индексация файла
- **THEN** класс `TestDsValueFieldParam` сохранён в `pas_classes` с parent class `TDsValuesTestBase`

#### Scenario: Ссылка на класс не является объявлением класса

- **GIVEN** объявление `TClassRef = class of TObject;`
- **WHEN** выполняется индексация файла
- **THEN** `TClassRef` отсутствует в `pas_classes`

#### Scenario: Forward-объявление класса

- **GIVEN** объявление `TFoo = class;`
- **WHEN** выполняется индексация файла
- **THEN** класс `TFoo` сохранён в `pas_classes` с пустым parent class

### Requirement: Извлечение DFM forms и components

Система SHALL извлекать из DFM-файлов определения форм (с `form_name`, `form_class`, `caption`) и компонентов (с `component_name`, `component_type`, `caption`, `parent_name`).

#### Scenario: Форма с компонентами

- **GIVEN** DFM-файл с формой `AimCnt` класса `TAimCnt`, содержащей компонент `dlName: TLabel` с caption "Наименование"
- **WHEN** выполняется индексация файла
- **THEN** форма `AimCnt` сохранена в `dfm_forms` с class `TAimCnt` и caption
- **AND** компонент `dlName` сохранён в `dfm_components` с type `TLabel` и caption "Наименование"

### Requirement: Связь PAS-классов с DFM-формами

Система SHALL автоматически связывать PAS-классы с соответствующими DFM-формами по совпадению имени класса и имени формы, устанавливая прямую ссылку `dfm_form_id` в `pas_classes`.

#### Scenario: Автоматическая связь

- **GIVEN** PAS-файл с классом `TAimCnt` и DFM-файл с формой `AimCnt` класса `TAimCnt`
- **WHEN** выполняется постобработка индексации
- **THEN** в `pas_classes` для класса `TAimCnt` установлено `dfm_form_id` ссылающееся на форму `AimCnt`

### Requirement: Связь PAS-полей с DFM-компонентами

Система SHALL автоматически связывать поля PAS-классов с DFM-компонентами по совпадению имени поля и имени компонента, устанавливая прямую ссылку `dfm_component_id` в `pas_fields`.

#### Scenario: Привязка компонента к полю

- **GIVEN** PAS-класс `TMyForm` с полем `dlName: TLabel` и DLM-форма `MyForm` с компонентом `dlName` типа `TLabel`
- **WHEN** выполняется постобработка индексации
- **THEN** в `pas_fields` для поля `dlName` установлено `dfm_component_id` ссылающееся на компонент `dlName`

### Requirement: SQL-фрагменты в PAS-коде

Система SHALL извлекать SQL-фрагменты из PAS-методов (строковые литералы с SQL, встроенные запросы) и сохранять их в `query_fragments` с связью к родительскому методу. Строковые выражения и константы в PAS (concatenation, `const`-присваивания) разрешаются в итоговую SQL-строку через `resolvePasStringExpr` / `trackStringAssignment`, чтобы фрагмент попадал в `query_fragments` как раскрытый SQL, а не как сырая константа.

#### Scenario: Встроенный SQL-запрос

- **GIVEN** PAS-метод, содержащий строковый литерал `'SELECT * FROM tContract WHERE ID = :ID'`
- **WHEN** выполняется индексация файла
- **THEN** SQL-фрагмент сохранён в `query_fragments` с указанием родительского метода

#### Scenario: SQL из строковой константы

- **GIVEN** PAS с `const SQL_GET = 'SELECT * FROM tContract'` и использованием `SQL_GET` в методе
- **WHEN** выполняется индексация
- **THEN** `resolvePasStringExpr` разрешает `SQL_GET` в его значение, и SQL-фрагмент сохранён как `SELECT * FROM tContract`

### Requirement: Batch-резолв PAS↔DFM связей в постобработке

Система SHALL в постобработке (`indexer_postprocess_pas.go`) выполнять резолв PAS↔DFM связей батчами, а не построчными запросами: `FindLatestPASClassIDsByNames` (классы по именам), `FindLatestDFMFormIDsByClassNames` (формы по class-именам), `FindPASFieldDFMLinkCandidates` (кандидаты на link field↔component). Это устраняет N+1 запросов при больших проектах. Pending-сущности классов и методов накапливаются во время индексации и резолвятся глобально после завершения; для полей классов отложенный резолв не выполняется — привязка поля к классу внутрифайловая (см. требование «Резолв id PAS-сущностей внутри файловой транзакции»).

#### Scenario: Резолв 200 PAS-классов одним batch-запросом

- **GIVEN** в pending накопилось 200 PAS-классов для связывания с DFM-формами
- **WHEN** выполняется `postProcessPASPending`
- **THEN** все 200 имён резолвятся в ID одним batch-запросом `FindLatestPASClassIDsByNames`
- **AND** отсутствуют построчные `SELECT ... WHERE class_name = ?` (нет N+1)

#### Scenario: Field↔component через кандидатов

- **GIVEN** проиндексированные PAS-поля и DFM-компоненты
- **WHEN** выполняется `FindPASFieldDFMLinkCandidates`
- **THEN** возвращены кандидаты на link (поле + компонент по совпадению имени) одним запросом
- **AND** для каждого кандидата устанавливается `dfm_component_id` в `pas_fields`

### Requirement: Материализация владельца в symbols для method и component

При создании символов unified-индекса из PAS- и DFM-файлов индексатор
SHALL записывать в колонку `symbols.owner_name` ключ владельца символа:
для типа `method` — имя класса, как оно записано в декларации метода в
исходном коде (без нормализации регистра и без обрезки пробелов; к
значению применяется общая санитизация текста batch-вставки); для типа
`component` — класс (`form_class`) родительской формы того же DFM-файла,
известный в том же parse-проходе; для всех остальных типов символов
значение остаётся пустой строкой (DEFAULT колонки). Компоненты с
нерезолвнутой родительской формой символов не создают. Последующий
pending-резолв классов в постобработке SHALL NOT менять уже записанное
значение владельца (требование выполняется тривиально: методы с
нерезолвнутым классом символов не создают вовсе — см. сценарий
«Метод с классом вне юнита символа не создаёт», — поэтому pending-резолв
не имеет символов, на которые мог бы повлиять; фиксирует инвариант).

#### Scenario: Методы получают имя класса из декларации

- **GIVEN** PAS-файл с методами `Execute` классов `TFormA` и `TFormB`
- **WHEN** выполняется индексация файла
- **THEN** у обоих символов типа `method` колонка `owner_name` заполнена именем класса (`TFormA`, `TFormB`) как оно записано в коде
- **AND** у символа типа `class` в том же файле `owner_name` остаётся пустой строкой

#### Scenario: Компоненты получают класс родительской формы

- **GIVEN** DFM-файл с формой `AimCnt` класса `TAimCnt` и компонентом `dlName`
- **WHEN** выполняется индексация файла
- **THEN** у символа типа `component` `owner_name` равен `TAimCnt` — классу родительской формы того же файла

#### Scenario: Прочие типы символов без владельца

- **GIVEN** проиндексированные SQL-файл с процедурой и PAS-файл с unit
- **WHEN** выполняется поиск созданных символов в `symbols`
- **THEN** у символов типов `procedure` и `unit` `owner_name` остаётся пустой строкой

#### Scenario: Регистр написания класса в методе сохраняется

- **GIVEN** PAS-файл с классом `TFormA` и реализацией `procedure tforma.CaseRun` — регистр ссылки отличается от декларации класса
- **WHEN** выполняется индексация файла и постобработка
- **THEN** символ метода `CaseRun` имеет `owner_name = 'tforma'` — написание из кода метода
- **AND** метод резолвится в класс (регистронезависимый ключ), `pas_classes.class_name` остаётся `TFormA`

#### Scenario: Метод с классом вне юнита символа не создаёт

- **GIVEN** PAS-файл с реализацией `procedure TUnknownForm.Run`, где класс `TUnknownForm` не объявлен в этом юните
- **WHEN** выполняется индексация файла и постобработка
- **THEN** символ метода `Run` не создаётся (пре-существующее поведение, изменение его не расширяет)

#### Scenario: Переиндексация файла пересоздаёт владельца

- **GIVEN** ранее проиндексированный PAS-файл, изменённый на диске
- **WHEN** выполняется инкрементальный `update`
- **THEN** символы метода файла пересозданы каскадным удалением и повторной вставкой с актуальным `owner_name`
- **AND** отдельный reconcile `owner_name` не требуется

### Requirement: Диспетчеризация INC через PAS-пайплайн

Система SHALL индексировать файлы с расширением `.inc` через PAS-пайплайн:
контент INC-файла парсится Pascal-парсером наравне с PAS. Для фрагмента
без unit-декларации (unit-less) с извлечёнными сущностями система SHALL
создавать запись псевдо-юнита в `pas_units` — имя файла с расширением и
детерминированная строка начала, — под которой хранятся
classes/methods/fields и SQL-фрагменты, как у обычного PAS; INC без
сущностей псевдо-юнита не создаёт. Прочие механики PAS-пайплайна (связи
PAS↔DFM, символы) применяются к INC-файлам без изменений. Счётчик
`INCFiles` SHALL инкрементироваться для каждого индексируемого `.inc`,
учитывать слияние статистики параллельных воркеров и попадать в
статистику прогона наравне с прочими языковыми счётчиками.

#### Scenario: INC с классом и методами

- **GIVEN** INC-файл `CLS_TDemo.inc` с фрагментом `type TDemo = class(TObject) procedure Run; end;` и без unit-строки
- **WHEN** выполняется индексация файла
- **THEN** создана запись `pas_units` с именем `CLS_TDemo.inc` (псевдо-юнит)
- **AND** класс `TDemo` сохранён в `pas_classes` с привязкой к INC-файлу и псевдо-юниту
- **AND** методы класса сохранены в `pas_methods`

#### Scenario: INC только с константами

- **GIVEN** INC-файл, содержащий только const-декларации
- **WHEN** выполняется индексация файла
- **THEN** файл учтён в счётчиках `INCFiles` и `FilesIndexed`
- **AND** сущностей и псевдо-юнита от файла не создано, ошибок нет

#### Scenario: Счётчик переживает слияние воркеров

- **GIVEN** параллельный прогон, несколько воркеров проиндексировали `.inc`-файлы
- **WHEN** выполняется слияние статистики воркеров
- **THEN** суммарный `INCFiles` равен общему числу проиндексированных INC-файлов
- **AND** счётчик виден в итоговой статистике прогона

#### Scenario: Инкрементальный update изменённого INC

- **GIVEN** ранее проиндексированный `.inc`-файл изменён на диске
- **WHEN** выполняется инкрементальный `update`
- **THEN** сущности старого поколения файла удалены (каскад), новые записаны

### Requirement: Извлечение include-директив {$I} из PAS и INC

Система SHALL извлекать из PAS- и INC-файлов директивы `{$I <путь>}` и
`{$INCLUDE <путь>}` (ключевое слово регистронезависимо, путь — текст до
закрывающей скобки) и записывать их в include-контур: строка в
`include_directives` с привязкой к файлу-хосту, include-путём и номером
строки; `resolved_file_id` на момент записи SHALL быть NULL (резолв
выполняется пакетно, см. capability include-resolution). Извлечение и запись
директив SHALL выполняться независимо от наличия unit-декларации в
хост-файле (unit-less INC-хосты записывают свои директивы). Директивы
скобочной формы `(*$I*)`, а также значения с пустым путём SHALL
игнорироваться без ошибок. Хосты без include-директив обрабатываются как
раньше — новых строк `include_directives` не создают.

#### Scenario: PAS-хост с директивой

- **GIVEN** PAS-файл со строкой `{$I KERNEL.INC}` на строке 9
- **WHEN** выполняется индексация файла
- **THEN** создана строка `include_directives`: файл-хост, include_path `KERNEL.INC`, line_number 9
- **AND** `resolved_file_id` на момент записи NULL

#### Scenario: Вложенная директива в INC

- **GIVEN** INC-файл с директивой `{$INCLUDE Required2.inc}`
- **WHEN** выполняется индексация файла
- **THEN** строка `include_directives` создана с файлом-хостом INC-файла

#### Scenario: Регистр ключевого слова не важен

- **GIVEN** PAS-файл с директивами `{$i core.inc}` и `{$Include Intf.inc}`
- **WHEN** выполняется индексация файла
- **THEN** обе директивы извлечены

#### Scenario: Хост без директив

- **GIVEN** PAS-файл без `{$I}`/`{$INCLUDE}`
- **WHEN** выполняется индексация файла
- **THEN** строк `include_directives` от файла не создано
- **AND** прочее поведение файла не изменилось

#### Scenario: Директива в комментарии не извлекается

- **GIVEN** PAS-файл, где `{$I old.inc}` стоит внутри `//`-комментария
  или внутри многострочного `{ ... }`-блока комментариев
- **WHEN** выполняется индексация файла
- **THEN** строка `include_directives` для `old.inc` не создана

### Requirement: Резолв id PAS-сущностей внутри файловой транзакции

Система SHALL резолвить id PAS-сущностей (unit, классы, методы) внутри
файловой транзакции только lookups'ами по индексируемым ключам (`file_id`,
`unit_id`); lookups per-file пайплайна SHALL NOT выполнять полнотабличных
сканов `pas_fields`/`pas_classes`, их стоимость SHALL NOT зависеть от размера
таблиц. Идентификаторы полей классов SHALL NOT резолвиться обратной выборкой
по юниту: привязка поля к классу выполняется в момент вставки по классам того
же файла; отложенный (pending) резолв привязки полей к классам отсутствует —
это не затрагивает pending-резолв классов и методов и связи PAS↔DFM (см.
требование «Batch-резолв PAS↔DFM связей в постобработке»). Состав
записываемых сущностей (поля с привязкой к классу, символы, связи) SHALL
оставаться полным: удаление обратной выборки не должно менять содержимое
индекса.

#### Scenario: Поля записываются без обратной выборки id

- **GIVEN** PAS-файл с классом `TMyForm` и полями `dlName`, `OKButton`
- **WHEN** выполняется индексация файла
- **THEN** поля сохранены в `pas_fields` с `class_id` класса `TMyForm` того же файла
- **AND** символы и привязки классов/методов файла созданы без изменений
- **AND** обратная выборка id полей по юниту (запрос, сканирующий `pas_fields`) не выполняется

#### Scenario: Lookup классов юнита использует индекс

- **GIVEN** БД со схемой текущей версии и заполненной таблицей `pas_classes`
- **WHEN** выполняется индексация PAS-файла и выборка классов его юнита
- **THEN** план запроса использует индекс по `pas_classes(unit_id)`, а не последовательное сканирование (структурная проверка плана при отключённом seq scan)

#### Scenario: Инкрементальный update пересоздаёт поля без обратной выборки

- **GIVEN** ранее проиндексированный PAS-файл с классом и полями, изменённый на диске
- **WHEN** выполняется инкрементальный `update`
- **THEN** поля файла пересозданы каскадным удалением и повторной вставкой с привязкой к классу того же файла
- **AND** обратная выборка id полей по юниту не выполняется

## Related code

- `internal/parser/pas/pas_parser.go` — `Parse`, извлечение units, classes, methods, fields, SQL fragments, include-директив `{$I}`/`{$INCLUDE}`, `resolvePasStringExpr`, `trackStringAssignment`
- `internal/parser/dfm/` — DFM-парсер: forms, components, captions
- `internal/indexer/indexer_sql_pas.go` — `parsePASFile`, `parseDFMFile`
- `internal/indexer/indexer_postprocess_pas.go` — постобработка: `postProcessPASPending`, batch-резолв связей
- `internal/store/db_insert_pas.go` — batch insert для PAS entities
- `internal/store/db_insert_dfm.go` — batch insert для DFM entities
- `internal/store/db_lookup_pas.go` — `FindLatestPASClassIDsByNames`, `FindLatestDFMFormIDsByClassNames`, `FindPASFieldDFMLinkCandidates`, lookup + batch update DFM links

## Notes

- PAS-файлы читаются в кодировке CP1251
- DFM-файлы читаются в кодировке CP1251
- Связь PAS↔DFM устанавливается в постобработке после индексации всех файлов
- Batch-резолв связей (через `FindLatestPASClassIDsByNames` и т.п.) устраняет N+1 запросов при больших проектах
- `resolvePasStringExpr` / `trackStringAssignment` разрешают строковые выражения и константы в итоговый SQL-фрагмент, чтобы `query_fragments` содержали раскрытый SQL
