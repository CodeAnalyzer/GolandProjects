## MODIFIED Requirements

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
