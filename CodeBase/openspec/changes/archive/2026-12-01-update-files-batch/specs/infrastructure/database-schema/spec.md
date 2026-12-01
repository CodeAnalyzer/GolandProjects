## MODIFIED Requirements

### Requirement: Управление scan runs

Система SHALL отслеживать запуски сканирования через таблицу `scan_runs` с метаданными: start_time, end_time, status, total_files, processed_files. Колонка `root_path` записи SHALL равняться `root_path` конфигурации (identity-корню) во всех режимах прогона — включая скоупированные (`update -p <каталог>`, `update --files <список>`): каталог обхода или список файлов не подменяют `root_path` записи. Скоуп прогона отражается в выводе команды (баннер и сводка), а не в `scan_runs`.

#### Scenario: Завершённый scan run

- **GIVEN** запущенный `codebase init`
- **WHEN** инициализация завершена
- **THEN** в `scan_runs` создана запись со status `completed` и метаданными

#### Scenario: Скоупированный прогон записывает корень конфигурации

- **GIVEN** `root_path` конфигурации `D:/GITHUB/GolandProjects/FA`
- **WHEN** выполняется `codebase update -p D:/GITHUB/GolandProjects/FA/fa-contracts` (или `codebase update --files list.txt`)
- **THEN** запись `scan_runs` прогона имеет `root_path = D:/GITHUB/GolandProjects/FA`
- **AND** скоуп прогона виден в выводе команды (баннер/сводка), но не в `root_path` записи
