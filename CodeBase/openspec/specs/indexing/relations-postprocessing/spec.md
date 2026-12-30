# Relations Graph and Postprocessing

## Purpose

Построение графа связей между сущностями (procedures, tables, methods, forms, API contracts) и постобработка: связывание PAS↔DFM, извлечение вызовов процедур, разрешение retcode-констант, построение callback subscriber relations.

## Requirements

### Requirement: Граф связей между сущностями

Система SHALL строить направленный граф связей (relations) между всеми типами сущностей: SQL procedure → SQL procedure, SQL procedure → SQL table, query fragment → SQL table/procedure, report form → report field/param, VB function → query fragment, SQL procedure → API contract.

#### Scenario: Procedure вызывает table

- **GIVEN** процедура `ProcA`, содержащая `SELECT * FROM tContract`
- **WHEN** выполняется индексация и построение графа
- **THEN** в графе создана relation `selects_from` от `ProcA` к `tContract`

#### Scenario: Procedure реализует API contract

- **GIVEN** процедура `API_MyProc`, реализующая API-контракт `API_MyProc` (через `implements_contract`)
- **WHEN** выполняется индексация
- **THEN** в графе создана relation `implements_contract` от процедуры к контракту

#### Scenario: Procedure публикует event

- **GIVEN** процедура, вызывающая `API_INIT_EVENT` для события `OnAfterInsert`
- **WHEN** выполняется индексация
- **THEN** в графе создана relation `publishes_event` от процедуры к event-контракту

### Requirement: Типы relations

Система SHALL поддерживать следующие типы relations: `calls_procedure`, `selects_from`, `inserts_into`, `updates`, `deletes_from`, `references_table`, `executes_query`, `builds_query`, `implements_contract`, `executes_contract`, `publishes_event`, `subscribes_to_event`, `dispatches_to`, `dispatches_to_subscriber`, `has_field`, `has_param`, `uses_param`.

#### Scenario: Все типы relations

- **GIVEN** проиндексированный проект с различными типами связей
- **WHEN** выполняется `query relations --source-type procedure --source-name MyProc`
- **THEN** возвращены все relations исходящие от `MyProc` с указанием типа, цели и файла

### Requirement: Постобработка PAS↔DFM связей

Система SHALL в постобработке связывать PAS-классы с DFM-формами и PAS-поля с DFM-компонентами по совпадению имён, после завершения индексации всех файлов.

#### Scenario: Связывание после индексации

- **GIVEN** проиндексированные PAS и DFM файлы
- **WHEN** выполняется постобработка
- **THEN** PAS-классы связаны с DFM-формами через `dfm_form_id`
- **AND** PAS-поля связаны с DFM-компонентами через `dfm_component_id`

### Requirement: Постобработка вызовов процедур

Система SHALL в постобработке извлекать и сохранять вызовы процедур из query fragments и JS-кода, создавая relations `calls_procedure`. Имена целевых процедур собираются из pending-сущностей и резолвятся в ID одним batch-запросом (`FindLatestSQLProcedureIDsByNames`), что устраняет N+1 запросов. Построение relations параллелится чанками по `parallel` воркерам (`buildSQLProcedureCallRelationsParallel`) с дедупликацией результата по ключу `relationDedupKey` (source_type|source_id|target_type|target_id|relation_type|line_number).

#### Scenario: Вызов из query fragment

- **GIVEN** query fragment, содержащий `exec MyProc @Param = 1`
- **WHEN** выполняется постобработка
- **THEN** создана relation `calls_procedure` от родительской сущности к `MyProc`

#### Scenario: Batch-резолв имён процедур

- **GIVEN** pending-список из 200 уникальных имён вызываемых процедур
- **WHEN** выполняется `postProcessSQLProcedureCallRelations`
- **THEN** все 200 имён резолвятся в ID одним batch-запросом `FindLatestSQLProcedureIDsByNames`
- **AND** отсутствуют построчные `SELECT ... WHERE name = ?` запросы (нет N+1)

### Requirement: Разрешение retcode-констант

Система SHALL в постобработке заменять константы `LOC_RETCODE_*` в описаниях кодов возврата на их фактические значения из `ds_return_codes`.

#### Scenario: Замена константы

- **GIVEN** процедура с `RETURN LOC_RETCODE_SUCCESS`
- **WHEN** выполняется постобработка `ResolveRetCodeConstants`
- **THEN** константа `LOC_RETCODE_SUCCESS` заменена на числовое значение из `ds_return_codes`

### Requirement: Постобработка callback subscribers

Система SHALL в постобработке (глобально, после завершения Init/Update) перестраивать все `subscribes_to_event` relations, чтобы гарантировать полноту callback-подписок.

#### Scenario: Восстановление callback подписок

- **GIVEN** проиндексированный проект с API event-контрактами и callback-процедурами
- **WHEN** выполняется глобальная постобработка
- **THEN** все `subscribes_to_event` relations перестроены и полны

### Requirement: Report structure relations (`has_field`, `has_param`)

Система SHALL после индексации RPT-файла строить relations между report form и его fields/params: `has_field` (report_form → report_field) и `has_param` (report_form → report_param). Резолв ID полей/параметров выполняется батчами через `FindReportFieldIDsByForm` / `FindReportParamIDsByForm` (по составному ключу `name|line_number`), что устраняет N+1 запросов. Дубликаты отсеиваются по составному ключу `source|target|type|line`.

#### Scenario: Form со ссылкой на field

- **GIVEN** проиндексированный report form `MyForm` с полями `AccountID` (line 10) и `Amount` (line 20)
- **WHEN** выполняется `buildReportStructureRelations`
- **THEN** созданы relations `has_field` от `MyForm` к `AccountID` и `Amount`
- **AND** ID полей резолвятся одним batch-запросом `FindReportFieldIDsByForm`

#### Scenario: Form с параметрами

- **GIVEN** report form `MyForm` с параметрами `DateFrom` и `DateTo`
- **WHEN** выполняется `buildReportStructureRelations`
- **THEN** созданы relations `has_param` от `MyForm` к `DateFrom` и `DateTo`

### Requirement: Report param usage relations (`uses_param`)

Система SHALL для каждого query fragment внутри RPT-файла строить relations `uses_param` от `query_fragment` к `report_param`, если текст fragment-а ссылается на параметр (паттерны `%Param`, `:Param`, `@Param`, `[Param]`, голое имя). ID fragments и params резолвятся батчами (`FindQueryFragmentIDsByFileAndHash`, `FindReportParamIDsByForm`); дубликаты отсеиваются.

#### Scenario: Fragment ссылается на параметр

- **GIVEN** query fragment с текстом `WHERE date >= :DateFrom` внутри report form `MyForm`
- **WHEN** выполняется `buildReportParamUsageRelations`
- **THEN** создана relation `uses_param` от fragment-а к параметру `DateFrom`

#### Scenario: Fragment без ссылок на параметры

- **GIVEN** query fragment `SELECT 1` без ссылок на параметры формы
- **WHEN** выполняется `buildReportParamUsageRelations`
- **THEN** relations `uses_param` не создаются

### Requirement: VB function → query fragment relations (`executes_query`)

Система SHALL для каждой VB function в RPT-файле строить relations `executes_query` от `vb_function` к `query_fragment`, если тело функции содержит имя компонента fragment-а (case-insensitive). ID functions и fragments резолвятся батчами (`FindVBFunctionIDsByForm`, `FindQueryFragmentIDsByFileAndHash`); дубликаты отсеиваются.

#### Scenario: VB function вызывает fragment

- **GIVEN** VB function `cmdOK_Click`, в теле которой упоминается компонент `grData`, и query fragment с `ComponentName = "grData"`
- **WHEN** выполняется `buildVBFunctionQueryRelations`
- **THEN** создана relation `executes_query` от `cmdOK_Click` к fragment-у

#### Scenario: VB function без fragment-ов

- **GIVEN** VB function `Form_Load`, не ссылающаяся ни на один компонент fragment-а
- **WHEN** выполняется `buildVBFunctionQueryRelations`
- **THEN** relations `executes_query` не создаются

### Requirement: Вложенный параллелизм фрагментных relations

Система SHALL запускать четыре глобальных резолва fragment-ных relations параллельно внутри одного из пяти верхних постпроцессоров: (1) fragment refs (PAS/JS → query fragment), (2) JS call refs, (3) T01 subscriber refs, (4) API macro refs — через `postProcessAllFragmentRelations` с `sync.WaitGroup` из 4 горутин. Каждый из них использует собственный batch-резолв имён контрактов/процедур (`FindLatestAPIContractIDsByNamesAndKinds`, `FindLatestSQLProcedureIDsByNames`, `FindLatestEventContractIDsByNames`), что устраняет N+1 запросов.

#### Scenario: Параллельный резолв 4 видов fragment relations

- **GIVEN** проиндексированный проект с fragment refs, JS calls, T01 subscribers и API macro refs
- **WHEN** выполняется `postProcessAllFragmentRelations`
- **THEN** все 4 резолва выполняются параллельно (4 горутины)
- **AND** каждый использует собственный batch-резолв имён в ID
- **AND** дубликаты отношений отсеиваются

### Requirement: Извлечение depends_on_capability из паттерна "поддомену/поддоменам"

Система SHALL извлекать relations `depends_on_capability` из текста spec-файла при обнаружении паттерна "поддомену" или "поддоменам" с последующим списком slug'ов в backtick-обёртке. Двоеточие после слова опционально. Каждому резолвнутому slug'у создаётся relation с `confidence: "notes"`.

#### Scenario: Поддомены без двоеточия

- **GIVEN** spec-файл capability `consumer-cession` с текстом в Notes: "Подробные спецификации по каждому поддомену: `portfolio-management`, `nominal-calculation`, `purchase`"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** созданы relations `depends_on_capability` от `consumer-cession` к `consumer-cession/portfolio-management`, `consumer-cession/nominal-calculation`, `consumer-cession/purchase` с `confidence: "notes"`

#### Scenario: Поддомены с двоеточием

- **GIVEN** spec-файл capability `my-domain` с текстом: "Поддоменам: `child-a`, `child-b`"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** созданы relations `depends_on_capability` от `my-domain` к `my-domain/child-a` и `my-domain/child-b`

### Requirement: Опциональное двоеточие в маркере "Связан с доменами"

Система SHALL распознавать маркер "Связан с доменами" как с двоеточием, так и без него. Slug'и извлекаются из backtick-обёрток и резолвятся через `resolveSlug` с sibling-префиксом. Также система SHALL распознавать сокращённую форму "Связан с" без слова "доменами" с backtick-wrapped slug'ами.

#### Scenario: Связан с доменами без двоеточия

- **GIVEN** spec-файл capability `consumer-cession` с текстом в Notes: "Связан с доменами `consumer-credit`, `api-credit`, `client-ui-consumer`"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** созданы relations `depends_on_capability` от `consumer-cession` к `consumer-credit`, `api-credit`, `client-ui-consumer` с `confidence: "notes"`

#### Scenario: Связан с доменами с двоеточием

- **GIVEN** spec-файл capability `my-domain` с текстом: "Связан с доменами: `dep-a`, `dep-b`"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** созданы relations `depends_on_capability` от `my-domain` к `dep-a` и `dep-b`

#### Scenario: Связан с без слова доменами

- **GIVEN** spec-файл capability `consumer-pay-schedule` с текстом: "Связан с `consumer-credit` — графики привязаны к кредитным договорам"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** создана relation `depends_on_capability` от `consumer-pay-schedule` к `consumer-credit` с `confidence: "notes"`

### Requirement: Раскрытие иерархии capabilities в depends_on_capability

Система SHALL после извлечения прямых зависимостей раскрывать неявные связи по иерархии `parent_id` в обоих направлениях. При упоминании родительского домена создаются неявные зависимости на всех его детей. При упоминании дочернего домена создаётся неявная зависимость на его родителя. Неявные связи получают `confidence: "hierarchy"` и дедуплицируются с прямыми. Если source и target имеют общего родителя (siblings), child→parent расширение не создаётся, чтобы избежать циклов внутри одного домена.

#### Scenario: Упоминание родителя → зависимости на детей

- **GIVEN** capability `accrual-core` (parent) имеет детей `accrual-core/base-algorithms` и `accrual-core/accrual-engine`
- **AND** spec-файл capability `my-feature` содержит markdown-ссылку на `accrual-core`
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** создана прямая relation `depends_on_capability` от `my-feature` к `accrual-core` с `confidence: "explicit"`
- **AND** созданы неявные relations `depends_on_capability` от `my-feature` к `accrual-core/base-algorithms` и `accrual-core/accrual-engine` с `confidence: "hierarchy"`

#### Scenario: Упоминание ребёнка → зависимость на родителя

- **GIVEN** capability `accrual-core` (parent) имеет ребёнка `accrual-core/base-algorithms`
- **AND** spec-файл capability `my-feature` содержит markdown-ссылку на `accrual-core/base-algorithms`
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** создана прямая relation `depends_on_capability` от `my-feature` к `accrual-core/base-algorithms` с `confidence: "explicit"`
- **AND** создана неявная relation `depends_on_capability` от `my-feature` к `accrual-core` с `confidence: "hierarchy"`

#### Scenario: Дедупликация прямых и иерархических связей

- **GIVEN** capability `accrual-core` имеет ребёнка `accrual-core/base-algorithms`
- **AND** spec-файл capability `my-feature` явно упоминает оба slug'а: `accrual-core` и `accrual-core/base-algorithms`
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** для каждого target_id существует ровно одна relation (прямая имеет приоритет над иерархической)

### Requirement: Извлечение depends_on_capability из паттерна "Связи с доменами"

Система SHALL извлекать relations `depends_on_capability` из текста spec-файла при обнаружении маркера "Связи с доменами" (множественное число, в отличие от существующего "Связан с доменами"). Slug'и извлекаются из круглых скобок в формате `description (slug, slug)` после двоеточия. Каждому резолвнутому slug'у создаётся relation с `confidence: "notes"`.

#### Scenario: Связи с доменами со slugs в скобках

- **GIVEN** spec-файл capability `card-registers` с текстом в Notes: "Связи с доменами: card-transaction (обороты транзакций), card-commission (комиссии), card-loyalty (кэшбэк/бонусы)"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** созданы relations `depends_on_capability` от `card-registers` к `card-transaction`, `card-commission`, `card-loyalty` с `confidence: "notes"`

#### Scenario: Связи с доменами с несколькими slugs в одних скобках

- **GIVEN** spec-файл capability `card-transaction` с текстом в Notes: "Связи с другими доменами: процессинговый центр (card-proccenter, card-race-export) — загрузка рейсов из ПЦ"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** созданы relations `depends_on_capability` от `card-transaction` к `card-proccenter` и `card-race-export` с `confidence: "notes"`

### Requirement: Извлечение depends_on_capability из паттерна "Связи с другими spec"

Система SHALL извлекать relations `depends_on_capability` из текста spec-файла при обнаружении маркера "Связи с другими spec" (plain text, без backticks). Slug'и извлекаются как первые слова перед круглыми скобками с описанием в формате `slug (description)`. Каждому резолвнутому slug'у создаётся relation с `confidence: "notes"`.

#### Scenario: Связи с другими spec со slugs без backticks

- **GIVEN** spec-файл capability `operations` с текстом в Notes: "Связи с другими spec: chart-accounts (контроль остатка при вводе, красное сальдо), memorial-orders (создание МО по проводкам CreateMOByOper), balances (расчёт остатков из tOperPart)"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** созданы relations `depends_on_capability` от `operations` к `chart-accounts`, `memorial-orders`, `balances` с `confidence: "notes"`

#### Scenario: Связи с другими spec с запятыми внутри описания

- **GIVEN** spec-файл capability `infrastructure` с текстом: "Связи с другими spec: chart-accounts (плана счетов, USEOLDNUMBER/STRATEGY_CHECKREST, скрипты Указаний ЦБ), oper-dates (DAYS_RESET, DATE_302P)"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** созданы relations `depends_on_capability` от `infrastructure` к `chart-accounts` и `oper-dates` с `confidence: "notes"`

### Requirement: Извлечение depends_on_capability из паттерна "Связан с `slug`" без слова "доменами"

Система SHALL извлекать relations `depends_on_capability` из текста spec-файла при обнаружении маркера "Связан с" с последующими backtick-wrapped slug'ами, даже если слово "доменами" отсутствует. Каждому резолвнутому slug'у создаётся relation с `confidence: "notes"`.

#### Scenario: Связан с без слова доменами

- **GIVEN** spec-файл capability `consumer-pay-schedule` с текстом в Notes: "Связан с `consumer-credit` — графики привязаны к кредитным договорам"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** создана relation `depends_on_capability` от `consumer-pay-schedule` к `consumer-credit` с `confidence: "notes"`

#### Scenario: Связан с несколькими slugs без слова доменами

- **GIVEN** spec-файл capability `verification` с текстом: "Связан с `contract-coverage`, `object-coverage`, `assessment`, `elements`, `links`"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** созданы relations `depends_on_capability` от `verification` к `contract-coverage`, `object-coverage`, `assessment`, `elements`, `links` с `confidence: "notes"`

### Requirement: Извлечение depends_on_capability из паттерна "Связь с доменом «Name» (slug)"

Система SHALL извлекать relations `depends_on_capability` из текста spec-файла при обнаружении маркера "Связь с доменом" с названием домена в кавычках «» и slug'ом в круглых скобках. Slug извлекается из круглых скобок. Создаётся relation с `confidence: "notes"`.

#### Scenario: Связь с доменом со slug в скобках

- **GIVEN** spec-файл capability `object-coverage` с текстом в Notes: "Связь с доменом «Договоры обеспечения» (contract-coverage): объект привязывается к договору через DealID"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** создана relation `depends_on_capability` от `object-coverage` к `contract-coverage` с `confidence: "notes"`

#### Scenario: Несколько связей с доменами в одном Notes

- **GIVEN** spec-файл capability `assessment` с текстом: "Связь с доменом «Объекты обеспечения» (object-coverage): экспертные оценки... Связь с доменом «Договоры обеспечения» (contract-coverage): процентные ставки..."
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** созданы relations `depends_on_capability` от `assessment` к `object-coverage` и `contract-coverage` с `confidence: "notes"`

### Requirement: Извлечение depends_on_capability из паттерна "Связь с spec `slug`"

Система SHALL извлекать relations `depends_on_capability` из текста spec-файла при обнаружении маркера "Связь с spec" с последующим backtick-wrapped slug'ом. Создаётся relation с `confidence: "notes"`.

#### Scenario: Связь с spec с backtick-wrapped slug

- **GIVEN** spec-файл capability `change-interest-baserate` с текстом в Notes: "Связь с spec `consumer-credit`: договоры из `tContractCredit` — основная сущность домена consumer-credit"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** создана relation `depends_on_capability` от `change-interest-baserate` к `consumer-credit` с `confidence: "notes"`

### Requirement: Извлечение depends_on_capability из расширенного паттерна "см. `slug`"

Система SHALL извлекать relations `depends_on_capability` из текста spec-файла при обнаружении маркера "см." с последующим backtick-wrapped slug'ом, как в скобках "(см. `slug`)", так и без скобок "см. `slug`". Также распознаётся вариант "См. spec `slug`". Создаётся relation с `confidence: "inline"`.

#### Scenario: см. без скобок

- **GIVEN** spec-файл capability `operations` с текстом в Notes: "См. spec `exchange-rates` (курсы)"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** создана relation `depends_on_capability` от `operations` к `exchange-rates` с `confidence: "inline"`

#### Scenario: см. в скобках с путём

- **GIVEN** spec-файл capability `object-coverage/verification` с текстом: "(см. `contract-coverage/verification`). Общий механизм повторного ввода описан в `verification`"
- **WHEN** выполняется постобработка `postProcessSpecDependencies`
- **THEN** создана relation `depends_on_capability` от `object-coverage/verification` к `contract-coverage/verification` с `confidence: "inline"`

### Requirement: Резолв имён в scope ветки источника

Пост-обработка графа (вызовы процедур из query fragments и JS, PAS↔DFM
связи, API-макросы, фрагменты, резолв spec_code_mentions) SHALL резолвить
имена в scope файла-источника. Множество кандидатов SHALL быть ограничено
тремя ярусами: (1) копии в ветке источника; (2) копии в default-ветке того
же продукта; (3) копии в других продуктах (приоритет их default-веток,
затем больший id). Копии остальных веток того же продукта SHALL
исключаться из множества кандидатов: ребро в чужую релизную ветку того же
продукта не SHALL создаваться, а имя, не найденное среди кандидатов,
остаётся неразрешённым (pending/NULL). Внутри яруса (и между копиями
одного имени) приоритет SHALL определяться осями `not_generated`,
совпадения ветки источника, совпадения продукта, default-ветки и большего
id — в этом порядке. Для файла-источника без ветки (не-git файлы) scope
SHALL вырождаться в default-ветку продукта (если продукт известен) и
другие продукты. Существующая batch-механика резолва (одним запросом на
пачку имён, без N+1) SHALL сохраняться: scope передаётся в batch-запрос
группами по `(product, branch)` источников.

#### Scenario: Вызов процедуры в той же ветке

- **GIVEN** query fragment в ветке `fa-contracts-11-01-7`, вызывающий `MyProc`, и `MyProc` в develop и в `fa-contracts-11-01-7` с разными id
- **WHEN** выполняется пост-обработка вызовов
- **THEN** relation `calls_procedure` указывает на копию `MyProc` из `fa-contracts-11-01-7`

#### Scenario: Имя существует только в чужой ветке того же продукта

- **GIVEN** fragment в develop, вызывающий `OnlyInSP`, которая существует только в `fa-contracts-11-01-7`
- **WHEN** выполняется пост-обработка
- **THEN** relation не создаётся, ссылка остаётся неразрешённой (копии других веток того же продукта исключены из кандидатов)

#### Scenario: Общая утилита другого продукта

- **GIVEN** fragment в fa-contracts (develop), вызывающий `UTIL_X`, которая существует только в fa-gaap (develop)
- **WHEN** выполняется пост-обработка
- **THEN** relation `calls_procedure` создаётся на копию `UTIL_X` из fa-gaap (третий ярус кандидатов)

#### Scenario: Spec-упоминание резолвится в ветку спеки

- **GIVEN** спека в SP-worktree продукта fa-contracts упоминает процедуру `MyProc`, чьи копии есть в develop и в SP-линии
- **WHEN** выполняется пост-обработка spec_code_mentions
- **THEN** упоминание резолвится в копию из SP-линии (scope файла спеки)

#### Scenario: Batch-резолв с разными scope

- **GIVEN** pending-вызовы из файлов двух веток одного продукта
- **WHEN** выполняется `postProcessSQLProcedureCallRelations`
- **THEN** имена резолвятся batch-запросами, сгруппированными по scope источников, без построчных SELECT

### Requirement: Компактное хранение отложенных ссылок

Отложенные ссылки, накапливаемые при индексации до глобального резолва в
пост-обработке (ссылки query fragments на таблицы и вызываемые процедуры, вызовы
процедур из SQL-кода, JS-вызовы, T01-подписчики, API-макросы, классы и методы
PAS, ожидающие привязки), SHALL удерживать к моменту регистрации в накопителе
только сами идентификаторы: строковые поля MUST быть независимыми копиями, а не
срезами строк, стейтментов или содержимого исходного файла; для процедур-источников
SQL-вызовов SHALL храниться только проекция, необходимая резолву (имя, границы
строк, id), без описания, параметров и хеша тела. Повторяющиеся в пределах прогона
идентификаторы с одинаковыми байтами SHALL храниться одним экземпляром данных. Компактизация MUST NOT
изменять результат пост-обработки: множество и типы relations, дедупликация,
правила резолва и текст диагностических предупреждений (например, «class not
found» с именами класса, метода и путём файла) остаются прежними.

#### Scenario: Имя не удерживает исходный текст

- **GIVEN** SQL-файл, в строке длиной 1 МБ которого содержится `exec MyProc`
- **WHEN** файловая транзакция файла завершена и результат его парсинга освобождён
- **THEN** отложенная ссылка на `MyProc` удерживает строку длины имени, а не строку-источник и не содержимое файла

#### Scenario: Повторяющиеся имена хранятся одним экземпляром

- **GIVEN** 1000 query fragments из разных файлов ссылаются на таблицу `tContract`
- **WHEN** ссылки накоплены до пост-обработки
- **THEN** данные строки `tContract` в накопителе хранятся в одном экземпляре, на который ссылаются все 1000 ссылок
- **AND** на каждую ссылку остаются только заголовок строки и элемент слайса имён — копии данных строки на ссылку нет
- **AND** имя с другими байтами (например, записанное в другом регистре) хранится отдельным экземпляром

#### Scenario: Процедура-источник хранится проекцией

- **GIVEN** SQL-файл с процедурой, имеющей описание в блок-комментарии и список параметров
- **WHEN** вызовы процедур файла зарегистрированы в накопителе
- **THEN** накопитель хранит имя, границы строк и id процедуры-источника
- **AND** описание, параметры и хеш тела процедуры накопителем не удерживаются

#### Scenario: Результат пост-обработки неизменен

- **GIVEN** полная пересборка корпуса FA до и после компактизации
- **WHEN** выполняется пост-обработка вызовов процедур и fragment-ных relations
- **THEN** количество relations по каждому типу совпадает между прогонами
- **AND** предупреждения о ненайденных классах PAS содержат прежние имена классов, методов и пути файлов

## Related code

- `internal/indexer/pending_intern.go` — `internTable` (интерн идентификаторов на границе `addPending*`, ключ и значение — одна копия), `indexerSharedState.interned`
- `internal/indexer/indexer.go` — `PendingSQLCallFile` в проекции `pendingProcRef`/`pendingCallRef`; `indexer_relations.go` — `findPendingProcForLine`
- `internal/indexer/indexer_relations.go` — `buildReportStructureRelations`, `buildReportParamUsageRelations`, `buildVBFunctionQueryRelations`, `buildQueryFragmentRelations`, `extractReportParamRefs`, query-fragment helpers
- `internal/indexer/indexer_postprocess_pas.go` — постобработка PAS↔DFM (`FindLatestPASClassIDsByNames`, `FindLatestDFMFormIDsByClassNames`, `FindPASFieldDFMLinkCandidates`)
- `internal/indexer/indexer_postprocess_sql_calls.go` — `postProcessSQLProcedureCallRelations`, `buildSQLProcedureCallRelationsParallel`, `relationDedupKey`
- `internal/indexer/indexer_postprocess_retcode.go` — `ResolveRetCodeConstants`
- `internal/indexer/indexer_postprocess_callbacks.go` — перестроение callback subscribers
- `internal/indexer/indexer_postprocess_fragments.go` — `postProcessAllFragmentRelations` (4 параллельных резолва), `postProcessFragmentRelations`, `postProcessJSCallRelations`, `postProcessT01SubscriberRelations`, `postProcessAPIMacroRelations`, `buildAPIMacroRefRelations`
- `internal/indexer/runner.go` — `runPostProcessingParallel` (5 верхних постпроцессоров, `DeleteSubscribesToEventRelations` перед параллельным запуском)
- `internal/store/db_lookup_sql.go` — `FindLatestSQLProcedureIDsByNames`, `FindSQLProcedureIDsByFile` (batch-резолв)
- `internal/store/db_lookup_reports.go` — `FindReportFieldIDsByForm`, `FindReportParamIDsByForm` (batch-резолв с составным ключом name|line)
- `internal/store/db_lookup_j.go` — `FindJSFunctionIDRangesByFile`, `FindJSFunctionIDsByFile`, `FindLatestSMFInstrumentIDByFile`
- `internal/store/db_lookup_pas.go` — `FindLatestPASClassIDsByNames`, `FindPASFieldDFMLinkCandidates` (batch-резолв)
- `internal/store/api_store.go` — `FindLatestAPIContractIDsByNamesAndKinds`, `FindLatestEventContractIDsByNames` (batch-резолв)
- `internal/indexer/indexer_postprocess_spec_deps.go` — `postProcessSpecDependencies`, `extractCapabilityDeps`, `expandHierarchyDeps` (depends_on_capability parsing, hierarchy expansion)
- `internal/store/db_lookup_spec_deps.go` — `LoadAllSpecCapabilitiesForDeps` (batch-загрузка capabilities с parent_id)
- `internal/store/db_schema.go` — таблица `relations`

## Notes

- Callback subscriber relations перестраиваются глобально в постобработке, а не per-file, для предотвращения потерь при параллельной индексации
- `subscribes_to_event` relations удаляются (`DeleteSubscribesToEventRelations`) ДО запуска 5 параллельных постпроцессоров, чтобы не конкурировать с параллельным `COPY INTO relations`
- Retcode-константы извлекаются из H-файлов и сохраняются в `ds_return_codes` при индексации
- Граф связей используется для impact analysis и query inspect
- Все постпроцессоры используют batch-резолв имён/ключей в ID (а не построчные запросы) — устраняет N+1 при больших проектах (доработка по оптимизации индексации)
- Архитектура постобработки двухуровневая: 5 верхних постпроцессоров параллельны; один из них (`postProcessAllFragmentRelations`) внутри запускает ещё 4 параллельных резолва. Итого до 8 одновременных горутин постобработки
- `depends_on_capability` relations строятся в постобработке `postProcessSpecDependencies` из текстов spec-файлов (Purpose, Notes, Related code) по паттернам: markdown-ссылки, "Связан с доменами", "поддомену/поддоменам", inline "(см. `slug`)", cci-суффикс, `ExtractSpecReferences`
- Иерархическое расширение `expandHierarchyDeps` добавляет неявные связи parent→children и child→parent с `confidence: "hierarchy"`; siblings внутри одного домена не создают child→parent циклов
