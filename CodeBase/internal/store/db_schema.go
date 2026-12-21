package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
)

// CurrentSchemaVersion — маркер актуальной версии схемы в schema_migrations.
// КОНТРАКТ: любое изменение DDL-списка InitSchemaCtx (колонки, индексы,
// ограничения, миграции) требует bump этой версии — иначе fast-path
// пропустит проход и новое DDL молча не применится на существующих БД.
const CurrentSchemaVersion = "codebase_schema_v16"

const schemaInitLockKey = "codebase/schema-init"

// schemaMigrationsDDL — учётная таблица маркеров миграций. Используется и в
// основном DDL-списке, и в поблочной миграции таблиц сессий (та пишет маркеры
// до основного списка и при необходимости создаёт таблицу сама).
const schemaMigrationsDDL = "CREATE TABLE IF NOT EXISTS schema_migrations (\n\t\t\tversion TEXT PRIMARY KEY,\n\t\t\tapplied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()\n\t\t)"

// SchemaMigrationsDDL — DDL учётной таблицы миграций; нужен тестам, которые
// готовят БД предыдущей версии схемы вручную. Только для чтения в тестах.
func SchemaMigrationsDDL() string { return schemaMigrationsDDL }

// sessionLoadReloptions — пороги хранения таблиц-приёмников сессий RTI/TRC
// (change speedup-session-load, схема v15). Insert-triggered VACUUM и
// авто-ANALYZE не срабатывают при загрузке до 10 млн строк: формула PG —
// threshold + scale_factor × reltuples, поэтому «отключения» отдельным
// ключом нет, порог лишь вынесен за рабочие размеры (на больших таблицах —
// не чаще одного раза на удвоение числа строк). Вакуум мёртвых строк
// (после delete/prune) остаётся серверским. Статистику после загрузки
// обновляет явный ANALYZE в ParseFileToDB/rti.SaveSession.
const sessionLoadReloptions = "autovacuum_vacuum_insert_threshold = 10000000, " +
	"autovacuum_vacuum_insert_scale_factor = 1.0, " +
	"autovacuum_analyze_threshold = 10000000, " +
	"autovacuum_analyze_scale_factor = 1.0"

// InitSchema создаёт схему БД если она не существует
func (db *DB) InitSchemaCtx(ctx context.Context) error {
	// Fast-path: на БД с актуальным маркером версии DDL не выполняется и
	// advisory-lock не берётся — повторные init/update и read-only проверки
	// не конкурируют за DDL-блокировки (readonly-schema-policy).
	if err := db.CheckSchemaVersion(ctx); err == nil {
		return nil
	}
	// Из-за fast-path полный список выполняется только при создании схемы и
	// на переходах версии схемы (легаси-апгрейды). Data-фиксы в списке
	// (backfill-UPDATE/DELETE) — это ремонты легаси-БД: на свежей БД они
	// no-op (легаси-данных не бывает), на актуальной схеме — не выполняются.
	statements := []string{
		`CREATE TABLE IF NOT EXISTS scan_runs (
			id BIGSERIAL PRIMARY KEY,
			root_path TEXT NOT NULL,
			started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			finished_at TIMESTAMPTZ,
			status TEXT NOT NULL,
			files_scanned INTEGER NOT NULL DEFAULT 0,
			files_indexed INTEGER NOT NULL DEFAULT 0,
			errors_count INTEGER NOT NULL DEFAULT 0,
			encoding_refined INTEGER NOT NULL DEFAULT 0,
			xml_skipped INTEGER NOT NULL DEFAULT 0
		)`,
		// scan_runs-метрики прогонa (v4): кодировка уточнена детекцией по
		// содержимому / XML-файлы с graceful-skip. ADD COLUMN IF NOT EXISTS —
		// идемпотентный апгрейд существующих БД (CREATE TABLE выше новые
		// таблицы не трогает).
		`ALTER TABLE scan_runs ADD COLUMN IF NOT EXISTS encoding_refined INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE scan_runs ADD COLUMN IF NOT EXISTS xml_skipped INTEGER NOT NULL DEFAULT 0`,
		// Исход прогона по файлам (v13, change reduce-incremental-update-dead-tuples):
		// разбиение files_indexed на новые, переиндексированные и удалённые пути —
		// форензика dead-кортежей и churn по истории scan_runs без консольного
		// вывода прогона. Записи предыдущих прогонов сохраняют DEFAULT 0.
		`ALTER TABLE scan_runs ADD COLUMN IF NOT EXISTS files_added INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE scan_runs ADD COLUMN IF NOT EXISTS files_updated INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE scan_runs ADD COLUMN IF NOT EXISTS files_deleted INTEGER NOT NULL DEFAULT 0`,
	// Признак незавершённого пересчёта references_code (v14, change
	// spec-mentions-incremental-resolve): новая запись прогона создаётся с
	// TRUE, снимается после успешной пост-обработки spec_code_mentions у всех
	// записей; запись предыдущего прогона с TRUE заставляет следующий прогон
	// выполнить полный резолв. DEFAULT TRUE относит к «незавершённым» и записи
	// предыдущих прогонов — первый прогон после апгрейда полный (проверка
	// эквивалентности нового пути).
	`ALTER TABLE scan_runs ADD COLUMN IF NOT EXISTS spec_mentions_pending BOOLEAN NOT NULL DEFAULT TRUE`,
		`CREATE TABLE IF NOT EXISTS stats_snapshot (
			id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
			payload JSONB NOT NULL,
			lsa_generation TEXT NOT NULL DEFAULT '',
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		schemaMigrationsDDL,
		`CREATE TABLE IF NOT EXISTS ds_products (
			id BIGSERIAL PRIMARY KEY,
			product_name TEXT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		// ==== Релизные линии продуктов (мультиветочная индексация) ====
		// Один git-checkout (каталог-источник) = одна строка: продукт
		// (ds_product_id) + нормализованный ключ линии (branch_key, единая
		// нормализация internal/branchkey с манифестом dsinfo). branch_name —
		// сырое имя git-ветки; is_default помечает default-ветку продукта
		// (indexer.default_branch, обычно develop); commit_sha — HEAD скана.
		`CREATE TABLE IF NOT EXISTS ds_products_branch (
			id BIGSERIAL PRIMARY KEY,
			ds_product_id BIGINT NOT NULL REFERENCES ds_products(id) ON DELETE CASCADE,
			branch_name TEXT NOT NULL,
			branch_key TEXT NOT NULL,
			path TEXT NOT NULL,
			commit_sha TEXT NOT NULL DEFAULT '',
			is_default BOOLEAN NOT NULL DEFAULT FALSE,
			indexed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS uniq_ds_products_branch_product_key
			ON ds_products_branch(ds_product_id, branch_key)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS uniq_ds_products_branch_path
			ON ds_products_branch(path)`,
		`CREATE INDEX IF NOT EXISTS idx_ds_products_branch_product
			ON ds_products_branch(ds_product_id)`,
		`CREATE TABLE IF NOT EXISTS files (
			id BIGSERIAL PRIMARY KEY,
			scan_run_id BIGINT NOT NULL REFERENCES scan_runs(id) ON DELETE CASCADE,
			ds_product_id BIGINT REFERENCES ds_products(id) ON DELETE SET NULL,
			path TEXT NOT NULL,
			rel_path TEXT NOT NULL,
			extension TEXT NOT NULL,
			size_bytes BIGINT NOT NULL DEFAULT 0,
			hash_sha256 TEXT NOT NULL,
			modified_at TIMESTAMPTZ NOT NULL,
			encoding TEXT,
			language TEXT,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		// Привязка файла к релизной линии источника (мультиветочная
		// индексация): для файлов из git-источников — id строки
		// ds_products_branch; вне источников — NULL. ALTER — для существующих
		// БД (CREATE TABLE IF NOT EXISTS не расширяет существующую таблицу).
		`ALTER TABLE files ADD COLUMN IF NOT EXISTS ds_product_branch_id BIGINT REFERENCES ds_products_branch(id) ON DELETE SET NULL`,
		// Признак генерируемой копии (*/UPLOAD/*, *.t01): файлы индексируются
		// как обычно, но деприоритизируются в name-based lookup'ах.
		// Backfill существующих записей — однократная именованная миграция
		// files_is_generated_backfill_v1 (см. после основного списка).
		`ALTER TABLE files ADD COLUMN IF NOT EXISTS is_generated BOOLEAN NOT NULL DEFAULT FALSE`,
		`CREATE TABLE IF NOT EXISTS symbols (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			symbol_name TEXT NOT NULL,
			symbol_type TEXT NOT NULL,
			entity_type TEXT NOT NULL,
			entity_id BIGINT NOT NULL,
			line_number INTEGER NOT NULL DEFAULT 0,
			signature TEXT,
			owner_name TEXT NOT NULL DEFAULT ''
		)`,
		// owner_name (v5): материализованный ключ владельца символа (класс для
		// method, класс формы для component) — устраняет per-row коррелированные
		// подзапросы владельца из ключа дедупа SearchSymbol/SearchInContent.
		// ADD COLUMN IF NOT EXISTS — идемпотентный апгрейд существующих БД;
		// заполнение легаси-строк — миграция symbols_owner_name_backfill_v1 ниже.
		`ALTER TABLE symbols ADD COLUMN IF NOT EXISTS owner_name TEXT NOT NULL DEFAULT ''`,
		`CREATE TABLE IF NOT EXISTS sql_procedures (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			proc_name TEXT NOT NULL,
			parameters JSONB,
			line_start INTEGER NOT NULL DEFAULT 0,
			line_end INTEGER NOT NULL DEFAULT 0,
			body_hash TEXT
		)`,
		// FTS-описания: header-описание процедуры и полнотекстовый вектор
		// (имя = вес A, описание = вес B). Вектор заполняется единым
		// идемпотентным проходом после фазы обхода (BackfillSearchVectors).
		`ALTER TABLE sql_procedures ADD COLUMN IF NOT EXISTS description TEXT`,
		`ALTER TABLE sql_procedures ADD COLUMN IF NOT EXISTS search_vector TSVECTOR`,
		`CREATE TABLE IF NOT EXISTS sql_tables (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			table_name TEXT NOT NULL,
			context TEXT NOT NULL,
			is_temporary BOOLEAN NOT NULL DEFAULT FALSE,
			line_number INTEGER NOT NULL DEFAULT 0,
			column_number INTEGER
		)`,
		`CREATE TABLE IF NOT EXISTS sql_columns (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			table_name TEXT NOT NULL,
			column_name TEXT NOT NULL,
			line_number INTEGER NOT NULL DEFAULT 0,
			column_number INTEGER
		)`,
		`CREATE TABLE IF NOT EXISTS sql_column_definitions (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			table_name TEXT NOT NULL,
			column_name TEXT NOT NULL,
			data_type TEXT NOT NULL,
			definition_kind TEXT NOT NULL DEFAULT 'create_table',
			line_number INTEGER NOT NULL DEFAULT 0,
			column_order INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS sql_index_definitions (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			table_name TEXT NOT NULL,
			index_name TEXT NOT NULL,
			index_fields TEXT,
			index_type TEXT,
			is_unique BOOLEAN NOT NULL DEFAULT FALSE,
			definition_kind TEXT NOT NULL DEFAULT 'create_index',
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS sql_index_definition_fields (
			id BIGSERIAL PRIMARY KEY,
			table_index_id BIGINT NOT NULL REFERENCES sql_index_definitions(id) ON DELETE CASCADE,
			field_name TEXT NOT NULL,
			field_order INTEGER NOT NULL DEFAULT 0,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS pas_units (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			unit_name TEXT NOT NULL,
			interface_uses JSONB,
			implementation_uses JSONB,
			line_start INTEGER NOT NULL DEFAULT 0,
			line_end INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS h_files_defines (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			define_name TEXT NOT NULL,
			define_value TEXT,
			define_type TEXT NOT NULL,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS js_functions (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			function_name TEXT NOT NULL,
			signature TEXT,
			line_start INTEGER NOT NULL DEFAULT 0,
			line_end INTEGER NOT NULL DEFAULT 0,
			scenario_type TEXT,
			parent_object TEXT
		)`,
		`CREATE TABLE IF NOT EXISTS js_constants (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			constant_name TEXT NOT NULL,
			constant_value TEXT,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS smf_instruments (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			instrument_name TEXT NOT NULL,
			brief TEXT,
			deal_object_id BIGINT,
			ds_module_id BIGINT,
			start_state TEXT,
			scenario_type TEXT,
			states JSONB,
			actions JSONB,
			accounts JSONB
		)`,
		`CREATE TABLE IF NOT EXISTS dfm_forms (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			form_name TEXT NOT NULL,
			form_class TEXT NOT NULL,
			caption TEXT,
			line_start INTEGER NOT NULL DEFAULT 0,
			line_end INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS dfm_components (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			form_id BIGINT NOT NULL REFERENCES dfm_forms(id) ON DELETE CASCADE,
			component_name TEXT NOT NULL,
			component_type TEXT NOT NULL,
			parent_name TEXT,
			caption TEXT,
			line_start INTEGER NOT NULL DEFAULT 0,
			line_end INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS report_forms (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			report_name TEXT NOT NULL,
			report_type TEXT NOT NULL,
			form_name TEXT,
			form_class TEXT,
			line_start INTEGER NOT NULL DEFAULT 0,
			line_end INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS report_fields (
			id BIGSERIAL PRIMARY KEY,
			report_form_id BIGINT NOT NULL REFERENCES report_forms(id) ON DELETE CASCADE,
			field_name TEXT NOT NULL,
			source_name TEXT,
			format_mask TEXT,
			options JSONB,
			line_number INTEGER NOT NULL DEFAULT 0,
			raw_text TEXT
		)`,
		`CREATE TABLE IF NOT EXISTS report_params (
			id BIGSERIAL PRIMARY KEY,
			report_form_id BIGINT NOT NULL REFERENCES report_forms(id) ON DELETE CASCADE,
			param_name TEXT NOT NULL,
			param_kind TEXT NOT NULL,
			component_type TEXT,
			data_type TEXT,
			lookup_form TEXT,
			lookup_table TEXT,
			lookup_column TEXT,
			key_column TEXT,
			required BOOLEAN NOT NULL DEFAULT FALSE,
			default_value TEXT,
			line_number INTEGER NOT NULL DEFAULT 0,
			raw_text TEXT
		)`,
		`CREATE TABLE IF NOT EXISTS vb_functions (
			id BIGSERIAL PRIMARY KEY,
			report_form_id BIGINT NOT NULL REFERENCES report_forms(id) ON DELETE CASCADE,
			function_name TEXT NOT NULL,
			function_type TEXT NOT NULL,
			signature TEXT,
			body_text TEXT,
			line_start INTEGER NOT NULL DEFAULT 0,
			line_end INTEGER NOT NULL DEFAULT 0,
			body_hash TEXT
		)`,
		`CREATE TABLE IF NOT EXISTS query_fragments (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			parent_type TEXT NOT NULL,
			parent_id BIGINT NOT NULL,
			component_name TEXT NOT NULL,
			component_type TEXT NOT NULL,
			query_text TEXT NOT NULL,
			query_hash TEXT,
			tables_referenced JSONB,
			context TEXT NOT NULL,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS include_directives (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			include_path TEXT NOT NULL,
			resolved_file_id BIGINT,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS pas_classes (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			unit_id BIGINT,
			class_name TEXT NOT NULL,
			parent_class TEXT,
			dfm_form_id BIGINT,
			line_start INTEGER NOT NULL DEFAULT 0,
			line_end INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS pas_methods (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			class_id BIGINT,
			unit_id BIGINT,
			method_name TEXT NOT NULL,
			signature TEXT,
			visibility TEXT,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS pas_fields (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			class_id BIGINT,
			field_name TEXT NOT NULL,
			field_type TEXT,
			dfm_component_id BIGINT,
			visibility TEXT,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		// Денормализация file_id на PAS-сущностях (ранее файл достигался только
		// через цепочку unit_id → pas_units → files): чинит generic-lookup
		// спек-упоминаний (JOIN files f ON f.id = e.file_id) и каскадное
		// удаление — до миграции классы/методы/поля оставались сиротами.
		// Каждое statement идемпотентно (образец — spec_usecase_steps.file_id).
		`ALTER TABLE pas_classes ADD COLUMN IF NOT EXISTS file_id BIGINT`,
		`ALTER TABLE pas_methods ADD COLUMN IF NOT EXISTS file_id BIGINT`,
		`ALTER TABLE pas_fields ADD COLUMN IF NOT EXISTS file_id BIGINT`,
		// Сироты с разрушенной цепочкой привязки (несуществующий/NULL unit_id
		// или class_id) недостижимы ни одним читающим запросом — удаляются до
		// backfill, иначе SET NOT NULL падает на незаполненных строках
		`DELETE FROM pas_classes WHERE NOT EXISTS (SELECT 1 FROM pas_units u WHERE u.id = pas_classes.unit_id)`,
		`DELETE FROM pas_methods WHERE NOT EXISTS (SELECT 1 FROM pas_units u WHERE u.id = pas_methods.unit_id)`,
		`DELETE FROM pas_fields WHERE NOT EXISTS (SELECT 1 FROM pas_classes c WHERE c.id = pas_fields.class_id)`,
		// Backfill без переиндексации: file_id стабилен (юнит не меняет файл)
		`UPDATE pas_classes SET file_id = u.file_id
		 FROM pas_units u
		 WHERE pas_classes.unit_id = u.id AND pas_classes.file_id IS NULL`,
		`UPDATE pas_methods SET file_id = u.file_id
		 FROM pas_units u
		 WHERE pas_methods.unit_id = u.id AND pas_methods.file_id IS NULL`,
		`UPDATE pas_fields SET file_id = u.file_id
		 FROM pas_classes c
		 JOIN pas_units u ON u.id = c.unit_id
		 WHERE pas_fields.class_id = c.id AND pas_fields.file_id IS NULL`,
		`ALTER TABLE pas_classes ALTER COLUMN file_id SET NOT NULL`,
		`ALTER TABLE pas_methods ALTER COLUMN file_id SET NOT NULL`,
		`ALTER TABLE pas_fields ALTER COLUMN file_id SET NOT NULL`,
		`DO $$
		BEGIN
			IF NOT EXISTS (
				SELECT 1 FROM pg_constraint
				WHERE conrelid = 'pas_classes'::regclass
				  AND conname = 'pas_classes_file_id_fkey'
			) THEN
				ALTER TABLE pas_classes
					ADD CONSTRAINT pas_classes_file_id_fkey
					FOREIGN KEY (file_id) REFERENCES files(id) ON DELETE CASCADE;
			END IF;
		END $$`,
		`DO $$
		BEGIN
			IF NOT EXISTS (
				SELECT 1 FROM pg_constraint
				WHERE conrelid = 'pas_methods'::regclass
				  AND conname = 'pas_methods_file_id_fkey'
			) THEN
				ALTER TABLE pas_methods
					ADD CONSTRAINT pas_methods_file_id_fkey
					FOREIGN KEY (file_id) REFERENCES files(id) ON DELETE CASCADE;
			END IF;
		END $$`,
		`DO $$
		BEGIN
			IF NOT EXISTS (
				SELECT 1 FROM pg_constraint
				WHERE conrelid = 'pas_fields'::regclass
				  AND conname = 'pas_fields_file_id_fkey'
			) THEN
				ALTER TABLE pas_fields
					ADD CONSTRAINT pas_fields_file_id_fkey
					FOREIGN KEY (file_id) REFERENCES files(id) ON DELETE CASCADE;
			END IF;
		END $$`,
		`CREATE TABLE IF NOT EXISTS api_business_objects (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			business_object TEXT NOT NULL,
			module_name TEXT,
			line_start INTEGER NOT NULL DEFAULT 0,
			line_end INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS api_contracts (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			business_object_id BIGINT,
			business_object TEXT,
			contract_name TEXT NOT NULL,
			contract_kind TEXT NOT NULL,
			object_type_id INTEGER,
			object_name_id BIGINT,
			api_version INTEGER,
			arch_approval INTEGER,
			implemented BOOLEAN NOT NULL DEFAULT FALSE,
			internal_use BOOLEAN NOT NULL DEFAULT FALSE,
			deprecated BOOLEAN NOT NULL DEFAULT FALSE,
			is_external BOOLEAN NOT NULL DEFAULT FALSE,
			owner_module TEXT,
			used_object_name TEXT,
			used_module_sys_name TEXT,
			short_description TEXT,
			full_description TEXT,
			line_start INTEGER NOT NULL DEFAULT 0,
			line_end INTEGER NOT NULL DEFAULT 0
		)`,
		// FTS-вектор контракта: имя = вес A, short/full_description = вес B
		`ALTER TABLE api_contracts ADD COLUMN IF NOT EXISTS search_vector TSVECTOR`,
		`CREATE TABLE IF NOT EXISTS api_contract_params (
			id BIGSERIAL PRIMARY KEY,
			contract_id BIGINT NOT NULL REFERENCES api_contracts(id) ON DELETE CASCADE,
			direction TEXT NOT NULL,
			param_name TEXT NOT NULL,
			prm_sub_object TEXT,
			type_name TEXT,
			required BOOLEAN NOT NULL DEFAULT FALSE,
			rus_name TEXT,
			description TEXT,
			ws_param_name TEXT,
			param_order INTEGER NOT NULL DEFAULT 0,
			is_virtual_link BOOLEAN NOT NULL DEFAULT FALSE,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS api_contract_tables (
			id BIGSERIAL PRIMARY KEY,
			contract_id BIGINT NOT NULL REFERENCES api_contracts(id) ON DELETE CASCADE,
			direction TEXT NOT NULL,
			table_name TEXT NOT NULL,
			ws_param_name TEXT,
			required BOOLEAN NOT NULL DEFAULT FALSE,
			rus_name TEXT,
			description TEXT,
			param_order INTEGER NOT NULL DEFAULT 0,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS api_contract_table_fields (
			id BIGSERIAL PRIMARY KEY,
			contract_table_id BIGINT NOT NULL REFERENCES api_contract_tables(id) ON DELETE CASCADE,
			field_name TEXT NOT NULL,
			type_name TEXT,
			required BOOLEAN NOT NULL DEFAULT FALSE,
			rus_name TEXT,
			description TEXT,
			ws_param_name TEXT,
			param_order INTEGER NOT NULL DEFAULT 0,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS api_business_object_params (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			business_object TEXT NOT NULL,
			param_name TEXT NOT NULL,
			prm_sub_object TEXT,
			type_name TEXT,
			ws_param_name TEXT,
			rus_name TEXT,
			description TEXT,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS api_business_object_tables (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			business_object TEXT NOT NULL,
			table_name TEXT NOT NULL,
			type_name TEXT,
			ws_param_name TEXT,
			rus_name TEXT,
			description TEXT,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS api_business_object_table_fields (
			id BIGSERIAL PRIMARY KEY,
			business_table_id BIGINT NOT NULL REFERENCES api_business_object_tables(id) ON DELETE CASCADE,
			field_name TEXT NOT NULL,
			type_name TEXT,
			ws_param_name TEXT,
			rus_name TEXT,
			description TEXT,
			param_order INTEGER NOT NULL DEFAULT 0,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS api_business_object_table_indexes (
			id BIGSERIAL PRIMARY KEY,
			business_table_id BIGINT NOT NULL REFERENCES api_business_object_tables(id) ON DELETE CASCADE,
			index_name TEXT NOT NULL,
			index_fields TEXT,
			index_type INTEGER NOT NULL DEFAULT 0,
			is_clustered BOOLEAN NOT NULL DEFAULT FALSE,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS api_business_object_table_index_fields (
			id BIGSERIAL PRIMARY KEY,
			table_index_id BIGINT NOT NULL REFERENCES api_business_object_table_indexes(id) ON DELETE CASCADE,
			field_name TEXT NOT NULL,
			field_order INTEGER NOT NULL DEFAULT 0,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS api_contract_return_values (
			id BIGSERIAL PRIMARY KEY,
			contract_id BIGINT NOT NULL REFERENCES api_contracts(id) ON DELETE CASCADE,
			value TEXT,
			return_type INTEGER NOT NULL DEFAULT 0,
			description TEXT,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS api_contract_contexts (
			id BIGSERIAL PRIMARY KEY,
			contract_id BIGINT NOT NULL REFERENCES api_contracts(id) ON DELETE CASCADE,
			context_name TEXT,
			type_name TEXT,
			rus_name TEXT,
			description TEXT,
			context_order INTEGER NOT NULL DEFAULT 0,
			context_value TEXT,
			is_virtual_link BOOLEAN NOT NULL DEFAULT FALSE,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS api_macro_invocations (
			id BIGSERIAL PRIMARY KEY,
			file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			procedure_name TEXT,
			macro_type TEXT NOT NULL,
			target_name TEXT NOT NULL,
			target_kind TEXT NOT NULL,
			line_number INTEGER NOT NULL DEFAULT 0,
			raw_text TEXT
		)`,
		`CREATE TABLE IF NOT EXISTS relations (
			id BIGSERIAL PRIMARY KEY,
			source_type TEXT NOT NULL,
			source_id BIGINT NOT NULL,
			target_type TEXT NOT NULL,
			target_id BIGINT NOT NULL,
			relation_type TEXT NOT NULL,
			confidence TEXT,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS ds_return_codes (
		id BIGSERIAL PRIMARY KEY,
		file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
		ret_code BIGINT NOT NULL,
		message TEXT NOT NULL,
		proc_name TEXT,
		module_id INTEGER
	)`,
		`CREATE TABLE IF NOT EXISTS memory_tables (
		id BIGSERIAL PRIMARY KEY,
		file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
		product_name TEXT NOT NULL,
		module_name TEXT NOT NULL DEFAULT '',
		table_name TEXT NOT NULL,
		line_number INTEGER NOT NULL DEFAULT 0
	)`,
		`CREATE TABLE IF NOT EXISTS reg_table_name (
		id BIGSERIAL PRIMARY KEY,
		file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
		table_name TEXT NOT NULL,
		line_number INTEGER NOT NULL DEFAULT 0
	)`,
		// Таблицы сессий RTI/TRC — UNLOGGED (схема v15, change speedup-session-load):
		// сессии — производные данные (перепарсинг стоит минут), WAL на 2.7 ГБ
		// за загрузку 1.4 ГБ трейса и ожидания его сброса — чистая потеря на
		// слабом диске. Цена: после аварийного останова сервера сохранённые
		// сессии отсутствуют (таблицы опустошаются при восстановлении), файлы
		// перепарсиваются. Все FK между таблицами одной сессии остаются внутри
		// кластера UNLOGGED; FK trc_events → trc_sessions снят (построчная
		// SPI-проверка, CASCADE приложением не использовался).
		`CREATE UNLOGGED TABLE IF NOT EXISTS rti_sessions (
			id BIGSERIAL PRIMARY KEY,
			file_path TEXT NOT NULL,
			session_name TEXT NOT NULL DEFAULT '',
			file_size BIGINT NOT NULL DEFAULT 0,
			parsed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			total_calls INTEGER NOT NULL DEFAULT 0,
			errors_count INTEGER NOT NULL DEFAULT 0,
			max_nest_level INTEGER NOT NULL DEFAULT 0,
			unparsed_lines INTEGER NOT NULL DEFAULT 0,
			client_events_count INTEGER NOT NULL DEFAULT 0,
			-- v16: состояние возобновляемого удаления (NULL — не удаляется)
			deleting_since TIMESTAMPTZ NULL
		)`,
		`CREATE UNLOGGED TABLE IF NOT EXISTS rti_calls (
			id BIGSERIAL PRIMARY KEY,
			session_id BIGINT NOT NULL REFERENCES rti_sessions(id) ON DELETE CASCADE,
			procedure TEXT NOT NULL,
			enter_line INTEGER NOT NULL DEFAULT 0,
			exit_line INTEGER NOT NULL DEFAULT 0,
			enter_time TIMESTAMPTZ,
			exit_time TIMESTAMPTZ,
			elapsed_ms INTEGER NOT NULL DEFAULT 0,
			nest_level INTEGER NOT NULL DEFAULT 0,
			module_id INTEGER NOT NULL DEFAULT 0,
			module_name TEXT,
			tran_count INTEGER NOT NULL DEFAULT 0,
			begin_cnt INTEGER NOT NULL DEFAULT 0,
			ret_val INTEGER,
			ret_val_context TEXT,
			parent_id BIGINT,
			spid INTEGER NOT NULL DEFAULT 0
		) WITH (` + sessionLoadReloptions + `)`,
		`CREATE UNLOGGED TABLE IF NOT EXISTS rti_params (
			id BIGSERIAL PRIMARY KEY,
			call_id BIGINT NOT NULL REFERENCES rti_calls(id) ON DELETE CASCADE,
			name TEXT NOT NULL,
			type TEXT NOT NULL,
			value TEXT
		) WITH (` + sessionLoadReloptions + `)`,
		`CREATE UNLOGGED TABLE IF NOT EXISTS rti_checkpoints (
			id BIGSERIAL PRIMARY KEY,
			call_id BIGINT NOT NULL REFERENCES rti_calls(id) ON DELETE CASCADE,
			label TEXT NOT NULL,
			timestamp TIMESTAMPTZ,
			elapsed_ms INTEGER NOT NULL DEFAULT 0,
			line_no INTEGER NOT NULL DEFAULT 0
		) WITH (` + sessionLoadReloptions + `)`,
		`CREATE UNLOGGED TABLE IF NOT EXISTS rti_blog_blocks (
			id         BIGSERIAL PRIMARY KEY,
			session_id BIGINT NOT NULL REFERENCES rti_sessions(id) ON DELETE CASCADE,
			call_id    BIGINT REFERENCES rti_calls(id) ON DELETE CASCADE,
			block_name TEXT NOT NULL,
			enter_time TIMESTAMPTZ,
			exit_time  TIMESTAMPTZ,
			elapsed_ms INTEGER NOT NULL DEFAULT 0,
			enter_line INTEGER NOT NULL DEFAULT 0,
			exit_line  INTEGER NOT NULL DEFAULT 0
		) WITH (` + sessionLoadReloptions + `)`,
		`CREATE UNLOGGED TABLE IF NOT EXISTS rti_blog_tables (
			id             BIGSERIAL PRIMARY KEY,
			session_id     BIGINT NOT NULL REFERENCES rti_sessions(id) ON DELETE CASCADE,
			call_id        BIGINT REFERENCES rti_calls(id) ON DELETE CASCADE,
			table_name     TEXT NOT NULL,
			columns_header TEXT,
			row_count      INTEGER NOT NULL DEFAULT 0,
			rows_data      TEXT,
			enter_line     INTEGER NOT NULL DEFAULT 0
		) WITH (` + sessionLoadReloptions + `)`,
		// ALTER для существующих БД, созданных до появления client_events_count
		// (CREATE TABLE IF NOT EXISTS не добавляет колонки в уже существующую таблицу).
		`ALTER TABLE rti_sessions ADD COLUMN IF NOT EXISTS client_events_count INTEGER NOT NULL DEFAULT 0`,
		`CREATE UNLOGGED TABLE IF NOT EXISTS trc_sessions (
			id BIGSERIAL PRIMARY KEY,
			file_path TEXT NOT NULL,
			session_name TEXT NOT NULL DEFAULT '',
			file_size BIGINT NOT NULL DEFAULT 0,
			parsed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			total_events INTEGER NOT NULL DEFAULT 0,
			provider_name TEXT,
			server_name TEXT,
			major_version INTEGER NOT NULL DEFAULT 0,
			minor_version INTEGER NOT NULL DEFAULT 0,
			build_number INTEGER NOT NULL DEFAULT 0,
			source_format TEXT NOT NULL DEFAULT 'trc_binary',
			-- v16: состояние возобновляемого удаления (NULL — не удаляется)
			deleting_since TIMESTAMPTZ NULL
		)`,
		`ALTER TABLE trc_sessions ADD COLUMN IF NOT EXISTS source_format TEXT NOT NULL DEFAULT 'trc_binary'`,
		// Reuse сессий при повторном парсинге того же файла:
		// file_hash — SHA-256 содержимого (hex), проставляется последним шагом
		// успешного разбора (прерванные/legacy-сессии остаются NULL);
		// parser_version — версия соответствующего парсера (инкрементируется
		// при изменении логики разбора). Partial unique index терпит legacy-NULL
		// и позволяет сосуществовать сессиям разных версий парсера.
		`ALTER TABLE rti_sessions ADD COLUMN IF NOT EXISTS file_hash TEXT`,
		`ALTER TABLE rti_sessions ADD COLUMN IF NOT EXISTS parser_version INTEGER`,
		`ALTER TABLE trc_sessions ADD COLUMN IF NOT EXISTS file_hash TEXT`,
		`ALTER TABLE trc_sessions ADD COLUMN IF NOT EXISTS parser_version INTEGER`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_rti_sessions_file_hash ON rti_sessions(file_hash, parser_version) WHERE file_hash IS NOT NULL`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_trc_sessions_file_hash ON trc_sessions(file_hash, parser_version) WHERE file_hash IS NOT NULL`,
		// Счётчик использования сессии (refcount): первый успешный parse — 1,
		// каждый reuse — +1, delete без --hard — -1 при > 1 (иначе окончательное
		// удаление). Legacy-строки получают 0 и ведут себя как раньше.
		`ALTER TABLE rti_sessions ADD COLUMN IF NOT EXISTS use_count INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE trc_sessions ADD COLUMN IF NOT EXISTS use_count INTEGER NOT NULL DEFAULT 0`,
		// Имя сессии по умолчанию — имя разобранного файла. Backfill идемпотентен:
		// заполняются только legacy-строки с пустым именем.
		`ALTER TABLE rti_sessions ADD COLUMN IF NOT EXISTS session_name TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE trc_sessions ADD COLUMN IF NOT EXISTS session_name TEXT NOT NULL DEFAULT ''`,
		`UPDATE rti_sessions SET session_name = substring(file_path from '[^/\\]+$') WHERE session_name = ''`,
		`UPDATE trc_sessions SET session_name = substring(file_path from '[^/\\]+$') WHERE session_name = ''`,
		// v16: состояние «удаляется» для возобновляемого batch-удаления.
		// Проставляется (с обнулением file_hash/parser_version) до первого
		// батча окончательного удаления; снимается удалением строки сессии.
		`ALTER TABLE rti_sessions ADD COLUMN IF NOT EXISTS deleting_since TIMESTAMPTZ NULL`,
		`ALTER TABLE trc_sessions ADD COLUMN IF NOT EXISTS deleting_since TIMESTAMPTZ NULL`,
		// Снимки декодированных колонок — TEXT с JSON-текстом (v15): их читает
		// только Go (unmarshalColumns), серверная jsonb-конвертация при вставке
		// (24–31 мкс/строку) — чистая потеря. FK на trc_sessions снят.
		`CREATE UNLOGGED TABLE IF NOT EXISTS trc_events (
			id             BIGSERIAL PRIMARY KEY,
			session_id     BIGINT NOT NULL,
			event_class    INTEGER NOT NULL DEFAULT 0,
			event_name     TEXT,
			text_data      TEXT,
			procedure      TEXT,
			spid           INTEGER,
			database_id    INTEGER,
			database_name  TEXT,
			application_name TEXT,
			login_name     TEXT,
			host_name      TEXT,
			start_time     TIMESTAMPTZ,
			end_time       TIMESTAMPTZ,
			duration_ms    BIGINT NOT NULL DEFAULT 0,
			cpu            BIGINT,
			reads          BIGINT,
			writes         BIGINT,
			row_counts     BIGINT,
			object_id      BIGINT,
			object_name    TEXT,
			event_sequence BIGINT,
			nest_level     INTEGER,
			line_number    INTEGER,
			error          INTEGER,
			severity       INTEGER,
			success        INTEGER,
			params         TEXT,
			columns        TEXT,
			parent_id      BIGINT,
			depth          INTEGER NOT NULL DEFAULT 0
		) WITH (` + sessionLoadReloptions + `)`,
		// ALTER для существующих БД, созданных до добавления parent_id/depth,
		// и заготовок без колонок снимков (ADD COLUMN IF NOT EXISTS добавляет
		// их с типом TEXT); jsonb существующих таблиц меняет поблочная
		// миграция migrateSessionTables.
		`ALTER TABLE trc_events ADD COLUMN IF NOT EXISTS parent_id BIGINT`,
		`ALTER TABLE trc_events ADD COLUMN IF NOT EXISTS depth INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE trc_events ADD COLUMN IF NOT EXISTS params TEXT`,
		`ALTER TABLE trc_events ADD COLUMN IF NOT EXISTS columns TEXT`,
		`CREATE UNLOGGED TABLE IF NOT EXISTS rti_client_events (
			id             BIGSERIAL PRIMARY KEY,
			session_id     BIGINT NOT NULL REFERENCES rti_sessions(id) ON DELETE CASCADE,
			parent_id      BIGINT,
			timestamp      TIMESTAMPTZ,
			level          TEXT,
			category       TEXT,
			class_name     TEXT,
			method_name    TEXT,
			pid            INTEGER NOT NULL DEFAULT 0,
			seq_no         INTEGER NOT NULL DEFAULT 0,
			line_no        INTEGER NOT NULL DEFAULT 0,
			kind           TEXT NOT NULL,
			elapsed_ms     INTEGER NOT NULL DEFAULT 0,
			payload        JSONB,
			server_call_id BIGINT REFERENCES rti_calls(id) ON DELETE SET NULL
		) WITH (` + sessionLoadReloptions + `)`,
		// Миграция legacy-FK rti_client_events.server_call_id: в старых БД
		// ограничение создано без правила удаления (NO ACTION), что ломает
		// batch-удаление rti_calls (rti delete/prune падают на FK). Guard по
		// confdeltype='a' делает пересоздание одноразовым: на свежей и уже
		// мигрированной схеме (confdeltype='n') — no-op.
		`DO $$
		BEGIN
			IF EXISTS (
				SELECT 1 FROM pg_constraint c
				JOIN pg_class t ON t.oid = c.conrelid
				WHERE c.conname = 'rti_client_events_server_call_id_fkey'
				  AND t.relname = 'rti_client_events'
				  AND c.confdeltype = 'a'
			) THEN
				ALTER TABLE rti_client_events
					DROP CONSTRAINT rti_client_events_server_call_id_fkey;
				ALTER TABLE rti_client_events
					ADD CONSTRAINT rti_client_events_server_call_id_fkey
					FOREIGN KEY (server_call_id) REFERENCES rti_calls(id)
					ON DELETE SET NULL;
			END IF;
		END $$`,
		// ==== Профили DiasoftSystemInfo (dsinfo) ====
		// Профиль — полный снимок DiasoftSystemInfo.csv: манифест продуктов
		// (dsinfo_products), клиентские модули (dsinfo_modules) и объекты БД
		// (dsinfo_procedures, ~63k строк). Идемпотентность parse — по
		// file_hash + parser_version (partial unique, как у RTI/TRC-сессий);
		// use_count не заводится: удаление профиля всегда окончательное.
		`CREATE TABLE IF NOT EXISTS dsinfo (
			id               BIGSERIAL PRIMARY KEY,
			file_path        TEXT NOT NULL,
			session_name     TEXT NOT NULL DEFAULT '',
			file_size        BIGINT NOT NULL DEFAULT 0,
			file_hash        TEXT,
			parser_version   INTEGER,
			db_server        TEXT NOT NULL DEFAULT '',
			db_name          TEXT NOT NULL DEFAULT '',
			client_alias     TEXT NOT NULL DEFAULT '',
			products_count   INTEGER NOT NULL DEFAULT 0,
			modules_count    INTEGER NOT NULL DEFAULT 0,
			procedures_count INTEGER NOT NULL DEFAULT 0,
			parsed_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_dsinfo_file_hash
			ON dsinfo(file_hash, parser_version) WHERE file_hash IS NOT NULL`,
		`CREATE INDEX IF NOT EXISTS idx_dsinfo_parsed_at ON dsinfo(parsed_at DESC)`,
		`CREATE TABLE IF NOT EXISTS dsinfo_products (
			id           BIGSERIAL PRIMARY KEY,
			dsinfo_id    BIGINT NOT NULL REFERENCES dsinfo(id) ON DELETE CASCADE,
			line_no      INTEGER NOT NULL DEFAULT 0,
			raw_name     TEXT NOT NULL,
			packet_ref   TEXT NOT NULL DEFAULT '',
			product_name TEXT NOT NULL,
			branch_key   TEXT NOT NULL,
			hotfix_name  TEXT NOT NULL DEFAULT ''
		)`,
		`CREATE INDEX IF NOT EXISTS idx_dsinfo_products_profile ON dsinfo_products(dsinfo_id)`,
		// 18 колонок секции «Модули» → 12 колонок: Addition*/PacketVersion*
		// во всех просмотренных файлах пусты; при обнаружении заполненных
		// схема расширяется аддитивно + bump parser_version.
		`CREATE TABLE IF NOT EXISTS dsinfo_modules (
			id               BIGSERIAL PRIMARY KEY,
			dsinfo_id        BIGINT NOT NULL REFERENCES dsinfo(id) ON DELETE CASCADE,
			file_name        TEXT NOT NULL,
			file_description TEXT NOT NULL DEFAULT '',
			module_name      TEXT NOT NULL DEFAULT '',
			product_version  INTEGER NOT NULL DEFAULT 0,
			product_release  INTEGER NOT NULL DEFAULT 0,
			product_issue    INTEGER NOT NULL DEFAULT 0,
			product_build    INTEGER NOT NULL DEFAULT 0,
			packet_name      TEXT NOT NULL DEFAULT '',
			hotfix_name      TEXT NOT NULL DEFAULT '',
			comments         TEXT NOT NULL DEFAULT '',
			file_hash        TEXT NOT NULL DEFAULT ''
		)`,
		`CREATE INDEX IF NOT EXISTS idx_dsinfo_modules_profile ON dsinfo_modules(dsinfo_id)`,
		`CREATE INDEX IF NOT EXISTS idx_dsinfo_modules_module  ON dsinfo_modules(dsinfo_id, module_name)`,
		// install_date хранится как TEXT: в файле встречаются dd/mm/yyyy hh:mm:ss,
		// dd.mm.yyyy и нулевая 01/01/1900 — неоднозначность d/m/y опасна, снимок
		// хранится «как есть».
		`CREATE TABLE IF NOT EXISTS dsinfo_procedures (
			id           BIGSERIAL PRIMARY KEY,
			dsinfo_id    BIGINT NOT NULL REFERENCES dsinfo(id) ON DELETE CASCADE,
			elem_schema  TEXT NOT NULL DEFAULT '',
			object_name  TEXT NOT NULL,
			install_date TEXT NOT NULL DEFAULT '',
			module_name  TEXT NOT NULL DEFAULT '',
			packet_name  TEXT NOT NULL DEFAULT '',
			source_file  TEXT NOT NULL DEFAULT '',
			state        INTEGER NOT NULL DEFAULT 0,
			status       TEXT NOT NULL DEFAULT '',
			comment      TEXT NOT NULL DEFAULT ''
		)`,
		`CREATE INDEX IF NOT EXISTS idx_dsinfo_procedures_profile ON dsinfo_procedures(dsinfo_id)`,
		`CREATE INDEX IF NOT EXISTS idx_dsinfo_procedures_object  ON dsinfo_procedures(dsinfo_id, object_name)`,
		`CREATE INDEX IF NOT EXISTS idx_dsinfo_procedures_packet  ON dsinfo_procedures(dsinfo_id, packet_name)`,
		`CREATE INDEX IF NOT EXISTS idx_dsinfo_procedures_module  ON dsinfo_procedures(dsinfo_id, module_name)`,
		// Singleton активного профиля: CHECK(id=1) + ON DELETE SET NULL — БД сама
		// держит инвариант «активный указывает на существующий профиль или NULL».
		`CREATE TABLE IF NOT EXISTS dsinfo_state (
			id               INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
			active_dsinfo_id BIGINT REFERENCES dsinfo(id) ON DELETE SET NULL
		)`,
		// ==== OpenSpec-артефакты финпродуктов ====
		// Профиль продукта: один на openspec-корень (config.yaml)
		`CREATE TABLE IF NOT EXISTS spec_configs (
			id              BIGSERIAL PRIMARY KEY,
			file_id         BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			ds_product_id   BIGINT REFERENCES ds_products(id) ON DELETE SET NULL,
			root_dir        TEXT,
			schema_name     TEXT,
			product_name    TEXT NOT NULL DEFAULT '',
			usecase_layout  TEXT NOT NULL DEFAULT 'none',   -- scenarios | usecases | business-processes | none
			id_style        TEXT NOT NULL DEFAULT 'dir',     -- dir | full_path
			cross_ref_style TEXT NOT NULL DEFAULT 'mixed',  -- explicit | notes | inline | mixed
			normative_lang  TEXT NOT NULL DEFAULT 'en',     -- en | ru
			traceability    TEXT NOT NULL DEFAULT 'none',   -- html_comment | pageid | none
			has_changes     BOOLEAN NOT NULL DEFAULT FALSE,
			has_audit       BOOLEAN NOT NULL DEFAULT FALSE,
			has_adr         BOOLEAN NOT NULL DEFAULT FALSE,
			coverage_metrics BOOLEAN NOT NULL DEFAULT FALSE,
			context_text    TEXT,
			search_vector   TSVECTOR
		)`,
		`ALTER TABLE spec_configs ADD COLUMN IF NOT EXISTS root_dir TEXT`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_spec_configs_product_root
			ON spec_configs(ds_product_id, root_dir)
			WHERE root_dir IS NOT NULL`,
		// ALTER для существующих БД: product_name создан как NOT NULL без DEFAULT
		`ALTER TABLE spec_configs ALTER COLUMN product_name SET DEFAULT ''`,
		// Capability: spec.md (или директория-контейнер без spec.md)
		`CREATE TABLE IF NOT EXISTS spec_capabilities (
			id              BIGSERIAL PRIMARY KEY,
			file_id         BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			spec_config_id  BIGINT NOT NULL REFERENCES spec_configs(id) ON DELETE CASCADE,
			ds_product_id   BIGINT REFERENCES ds_products(id) ON DELETE SET NULL,
			parent_id       BIGINT REFERENCES spec_capabilities(id) ON DELETE SET NULL,
			capability_name TEXT NOT NULL,                  -- slug: полный путь от specs/
			title           TEXT NOT NULL DEFAULT '',
			purpose         TEXT,
			notes           TEXT,
			related_code    TEXT,
			line_start      INTEGER NOT NULL DEFAULT 1,
			line_end        INTEGER NOT NULL DEFAULT 0,
			api_total       INTEGER,                        -- покрытие из Notes, NULL = считать из relations
			api_covered     INTEGER,
			code_total      INTEGER,
			code_listed     INTEGER,
			search_vector   TSVECTOR
		)`,
		`CREATE TABLE IF NOT EXISTS spec_requirements (
			id               BIGSERIAL PRIMARY KEY,
			file_id          BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			capability_id    BIGINT NOT NULL REFERENCES spec_capabilities(id) ON DELETE CASCADE,
			requirement_name TEXT NOT NULL,
			body_text        TEXT NOT NULL,
			line_start       INTEGER NOT NULL DEFAULT 0,
			line_end         INTEGER NOT NULL DEFAULT 0,
			req_order        INTEGER NOT NULL DEFAULT 0,
			search_vector    TSVECTOR
		)`,
		`CREATE TABLE IF NOT EXISTS spec_scenarios (
			id            BIGSERIAL PRIMARY KEY,
			file_id       BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			requirement_id BIGINT NOT NULL REFERENCES spec_requirements(id) ON DELETE CASCADE,
			scenario_name TEXT NOT NULL,
			given_text    TEXT,
			when_text     TEXT,
			then_text     TEXT,
			line_start    INTEGER NOT NULL DEFAULT 0,
			line_end      INTEGER NOT NULL DEFAULT 0,
			scn_order     INTEGER NOT NULL DEFAULT 0,
			search_vector TSVECTOR
		)`,
		`CREATE TABLE IF NOT EXISTS spec_usecases (
			id             BIGSERIAL PRIMARY KEY,
			file_id        BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			spec_config_id BIGINT NOT NULL REFERENCES spec_configs(id) ON DELETE CASCADE,
			usecase_name   TEXT NOT NULL,
			title          TEXT NOT NULL DEFAULT '',
			description    TEXT,
			actors         TEXT,
			preconditions  TEXT,
			postconditions TEXT,
			business_value TEXT,
			architecture   TEXT,
			data_schema    TEXT,
			source_dir     TEXT NOT NULL DEFAULT '',   -- scenarios | usecases | business-processes
			usecase_kind   TEXT NOT NULL DEFAULT '',   -- scenario | usecase | business-process
			page_id        BIGINT,                     -- Confluence pageId
			line_start     INTEGER NOT NULL DEFAULT 1,
			line_end       INTEGER NOT NULL DEFAULT 0,
			search_vector  TSVECTOR
		)`,
		`CREATE TABLE IF NOT EXISTS spec_usecase_steps (
			id          BIGSERIAL PRIMARY KEY,
			file_id     BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			usecase_id  BIGINT NOT NULL REFERENCES spec_usecases(id) ON DELETE CASCADE,
			flow_kind   TEXT NOT NULL DEFAULT 'main',  -- main | alternative
			step_order  INTEGER NOT NULL DEFAULT 0,
			step_text   TEXT NOT NULL,
			line_number INTEGER NOT NULL DEFAULT 0
		)`,
		`ALTER TABLE spec_usecase_steps ADD COLUMN IF NOT EXISTS file_id BIGINT`,
		`UPDATE spec_usecase_steps s
		 SET file_id = u.file_id
		 FROM spec_usecases u
		 WHERE s.usecase_id = u.id AND s.file_id IS NULL`,
		`ALTER TABLE spec_usecase_steps ALTER COLUMN file_id SET NOT NULL`,
		`DO $$
		BEGIN
			IF NOT EXISTS (
				SELECT 1 FROM pg_constraint
				WHERE conrelid = 'spec_usecase_steps'::regclass
				  AND conname = 'spec_usecase_steps_file_id_fkey'
			) THEN
				ALTER TABLE spec_usecase_steps
					ADD CONSTRAINT spec_usecase_steps_file_id_fkey
					FOREIGN KEY (file_id) REFERENCES files(id) ON DELETE CASCADE;
			END IF;
		END $$`,
		// Change: директория changes/<name>/; file_id = proposal.md (главный артефакт);
		// артефакты change — файлы под dir_path (files по префиксу пути)
		`CREATE TABLE IF NOT EXISTS spec_changes (
			id             BIGSERIAL PRIMARY KEY,
			file_id        BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			spec_config_id BIGINT NOT NULL REFERENCES spec_configs(id) ON DELETE CASCADE,
			change_name    TEXT NOT NULL,
			status         TEXT NOT NULL DEFAULT 'active', -- active | archived
			dir_path       TEXT NOT NULL,                  -- путь директории change от корня репо
			search_vector  TSVECTOR
		)`,
		// Delta-требование change: file_id = файл delta-спеки; пересоздаётся при изменении своего файла
		`CREATE TABLE IF NOT EXISTS spec_change_delta (
			id               BIGSERIAL PRIMARY KEY,
			file_id          BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			change_id        BIGINT NOT NULL REFERENCES spec_changes(id) ON DELETE CASCADE,
			section          TEXT NOT NULL,                -- ADDED | MODIFIED | REMOVED
			capability_slug  TEXT NOT NULL,
			requirement_name TEXT NOT NULL,
			body_text        TEXT NOT NULL,
			line_start       INTEGER NOT NULL DEFAULT 0,
			line_end         INTEGER NOT NULL DEFAULT 0
		)`,
		// Staging: сырые упоминания кода в спеках; резолвятся в relations(references_code) постпроцессором;
		// нерезолвнутые остаются как пробелы покрытия
		`CREATE TABLE IF NOT EXISTS spec_code_mentions (
			id           BIGSERIAL PRIMARY KEY,
			file_id      BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
			source_type  TEXT NOT NULL,                    -- spec_capability | spec_requirement | spec_scenario | spec_usecase
			source_id    BIGINT NOT NULL,
			mention_name TEXT NOT NULL,
			mention_kind TEXT NOT NULL DEFAULT 'unknown',  -- procedure | api | table | form | smf | method | unknown
			line_number  INTEGER NOT NULL DEFAULT 0
		)`,
		// Полнотекстовый слой: словарь LSA
		`CREATE TABLE IF NOT EXISTS spec_vocab (
			id         SERIAL PRIMARY KEY,
			generation TEXT NOT NULL DEFAULT 'legacy',
			term       TEXT NOT NULL,
			doc_freq   INTEGER NOT NULL,
			idf        DOUBLE PRECISION
		)`,
		// Полнотекстовый слой: LSA-векторы документов (embed_level='spec' → capability)
		`CREATE TABLE IF NOT EXISTS spec_embeddings (
			id           SERIAL PRIMARY KEY,
			generation   TEXT NOT NULL DEFAULT 'legacy',
			spec_id      BIGINT NOT NULL REFERENCES spec_capabilities(id) ON DELETE CASCADE,
			embed_level  TEXT NOT NULL DEFAULT 'spec',
			embed_text   TEXT NOT NULL,
			embedding    DOUBLE PRECISION[],
			embed_method TEXT NOT NULL DEFAULT 'tfidf-lsa',
			embed_dim    INTEGER NOT NULL DEFAULT 128,
			updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`ALTER TABLE spec_vocab ADD COLUMN IF NOT EXISTS generation TEXT NOT NULL DEFAULT 'legacy'`,
		`ALTER TABLE spec_embeddings ADD COLUMN IF NOT EXISTS generation TEXT NOT NULL DEFAULT 'legacy'`,
		`ALTER TABLE spec_vocab DROP CONSTRAINT IF EXISTS spec_vocab_term_key`,
		`DROP INDEX IF EXISTS idx_spec_vocab_term`,
		// LSA-публикации корпуса описаний (процедуры + контракты): без FK —
		// две родительские таблицы; согласованность через TRUNCATE при полной
		// пересборке и ротацию поколений
		`CREATE TABLE IF NOT EXISTS desc_vocab (
			id         SERIAL PRIMARY KEY,
			generation TEXT NOT NULL DEFAULT 'legacy',
			term       TEXT NOT NULL,
			doc_freq   INTEGER NOT NULL,
			idf        DOUBLE PRECISION
		)`,
		`CREATE TABLE IF NOT EXISTS desc_embeddings (
			id           SERIAL PRIMARY KEY,
			generation   TEXT NOT NULL DEFAULT 'legacy',
			entity_type  TEXT NOT NULL,
			entity_id    BIGINT NOT NULL,
			embed_text   TEXT NOT NULL,
			embedding    DOUBLE PRECISION[],
			embed_method TEXT NOT NULL DEFAULT 'tfidf-lsa',
			embed_dim    INTEGER NOT NULL DEFAULT 128,
			updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		// Фоновые задачи переобучения LSA (change lsa-retrain-off-critical-path):
		// постановка из пост-обработки init/update, обучение — отсоединённым
		// процессом; частичный уникальный индекс гарантирует не более одной
		// активной задачи на модель. Статусы: running | completed | failed | cancelled.
		`CREATE TABLE IF NOT EXISTS lsa_retrain_jobs (
			id           BIGSERIAL PRIMARY KEY,
			model        TEXT NOT NULL,
			status       TEXT NOT NULL,
			pid          INTEGER NOT NULL DEFAULT 0,
			started_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			fingerprint  TEXT NOT NULL DEFAULT '',
			generation   TEXT NOT NULL DEFAULT '',
			error        TEXT NOT NULL DEFAULT '',
			finished_at  TIMESTAMPTZ
		)`,
		`CREATE EXTENSION IF NOT EXISTS pg_trgm`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_ds_products_product_name ON ds_products(product_name)`,
		`CREATE INDEX IF NOT EXISTS idx_files_scan_run_id ON files(scan_run_id)`,
		`CREATE INDEX IF NOT EXISTS idx_files_ds_product_id ON files(ds_product_id)`,
		`CREATE INDEX IF NOT EXISTS idx_files_ds_product_branch_id ON files(ds_product_branch_id)`,
		`CREATE INDEX IF NOT EXISTS idx_files_extension ON files(extension)`,
		// text_pattern_ops (files.path — TEXT): LIKE-префиксные запросы без
		// привязки к collation — backfill привязок источников и подпутевые
		// update -p (change update-startup-visibility). Полнокорневая
		// загрузка состояния остаётся seq scan (LIKE покрывает все строки
		// корня — стоимость фазы в передаче, не в скане).
		`CREATE INDEX IF NOT EXISTS idx_files_path ON files(path text_pattern_ops)`,
		// Функциональные индексы поисковой нормализации путей (change
		// batch-include-resolution): ветки LOWER(path) = ANY(...) /
		// LOWER(rel_path) = ANY(...) пакетного резолва include-директив
		// получают индексный доступ вместо seq-скана files.
		`CREATE INDEX IF NOT EXISTS idx_files_lower_path ON files(LOWER(path))`,
		`CREATE INDEX IF NOT EXISTS idx_files_lower_rel_path ON files(LOWER(rel_path))`,
		`CREATE INDEX IF NOT EXISTS idx_symbols_file_id ON symbols(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_symbols_symbol_name_type_lower ON symbols(LOWER(symbol_name), symbol_type)`,
		`CREATE INDEX IF NOT EXISTS idx_symbols_symbol_name_trgm ON symbols USING GIN (symbol_name gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_symbols_signature_trgm ON symbols USING GIN (signature gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_symbols_entity_type_entity_id ON symbols(entity_type, entity_id)`,
		`CREATE INDEX IF NOT EXISTS idx_sql_procedures_file_id ON sql_procedures(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_sql_procedures_proc_name_lower ON sql_procedures(LOWER(proc_name))`,
		`CREATE INDEX IF NOT EXISTS idx_sql_procedures_proc_name_trgm ON sql_procedures USING GIN (proc_name gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_sql_tables_file_id ON sql_tables(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_sql_tables_table_name_lower ON sql_tables(LOWER(table_name))`,
		`CREATE INDEX IF NOT EXISTS idx_sql_tables_table_name_trgm ON sql_tables USING GIN (table_name gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_sql_tables_table_name_file_id ON sql_tables(table_name, file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_sql_columns_file_id ON sql_columns(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_sql_columns_table_name ON sql_columns(table_name)`,
		`CREATE INDEX IF NOT EXISTS idx_sql_column_definitions_file_id ON sql_column_definitions(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_sql_column_definitions_table_name ON sql_column_definitions(table_name)`,
		`CREATE INDEX IF NOT EXISTS idx_sql_column_definitions_lower_table_col ON sql_column_definitions(LOWER(table_name), LOWER(column_name))`,
		`CREATE INDEX IF NOT EXISTS idx_sql_index_definitions_file_id ON sql_index_definitions(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_sql_index_definitions_table_name ON sql_index_definitions(table_name)`,
		// LOWER(table_name): lookup свидетельств существования таблиц по видам
		// create_index/macro_create_index (BatchLookupTableExistenceEvidence).
		`CREATE INDEX IF NOT EXISTS idx_sql_index_definitions_table_name_lower ON sql_index_definitions(LOWER(table_name))`,
		`CREATE INDEX IF NOT EXISTS idx_sql_index_definitions_name ON sql_index_definitions(index_name)`,
		`CREATE INDEX IF NOT EXISTS idx_sql_index_definition_fields_index_id ON sql_index_definition_fields(table_index_id)`,
		`CREATE INDEX IF NOT EXISTS idx_pas_units_file_id ON pas_units(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_pas_classes_file_id ON pas_classes(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_pas_classes_unit_id ON pas_classes(unit_id)`,
		`CREATE INDEX IF NOT EXISTS idx_pas_methods_file_id ON pas_methods(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_pas_fields_file_id ON pas_fields(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_pas_methods_unit_id ON pas_methods(unit_id)`,
		`CREATE INDEX IF NOT EXISTS idx_pas_methods_class_id ON pas_methods(class_id)`,
		`CREATE INDEX IF NOT EXISTS idx_pas_methods_method_name_lower ON pas_methods(LOWER(method_name))`,
		`CREATE INDEX IF NOT EXISTS idx_pas_methods_method_name_trgm ON pas_methods USING GIN (method_name gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_h_files_defines_file_id ON h_files_defines(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_js_functions_file_id ON js_functions(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_js_functions_function_name_lower ON js_functions(LOWER(function_name))`,
		`CREATE INDEX IF NOT EXISTS idx_js_functions_function_name_trgm ON js_functions USING GIN (function_name gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_js_constants_file_id ON js_constants(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_js_constants_name ON js_constants(constant_name)`,
		`CREATE INDEX IF NOT EXISTS idx_smf_instruments_file_id ON smf_instruments(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_smf_instruments_instrument_name_lower ON smf_instruments(LOWER(instrument_name))`,
		`CREATE INDEX IF NOT EXISTS idx_smf_instruments_instrument_name_trgm ON smf_instruments USING GIN (instrument_name gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_dfm_forms_file_id ON dfm_forms(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_dfm_components_file_id ON dfm_components(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_dfm_components_form_id ON dfm_components(form_id)`,
		`CREATE INDEX IF NOT EXISTS idx_report_forms_file_id ON report_forms(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_report_forms_report_name_lower ON report_forms(LOWER(report_name))`,
		`CREATE INDEX IF NOT EXISTS idx_report_forms_report_name_trgm ON report_forms USING GIN (report_name gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_report_fields_report_form_id ON report_fields(report_form_id)`,
		`CREATE INDEX IF NOT EXISTS idx_report_fields_field_name_lower ON report_fields(LOWER(field_name))`,
		`CREATE INDEX IF NOT EXISTS idx_report_fields_field_name_trgm ON report_fields USING GIN (field_name gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_report_params_report_form_id ON report_params(report_form_id)`,
		`CREATE INDEX IF NOT EXISTS idx_report_params_param_name_lower ON report_params(LOWER(param_name))`,
		`CREATE INDEX IF NOT EXISTS idx_report_params_param_name_trgm ON report_params USING GIN (param_name gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_vb_functions_report_form_id ON vb_functions(report_form_id)`,
		`CREATE INDEX IF NOT EXISTS idx_vb_functions_function_name_lower ON vb_functions(LOWER(function_name))`,
		`CREATE INDEX IF NOT EXISTS idx_vb_functions_function_name_trgm ON vb_functions USING GIN (function_name gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_query_fragments_file_line ON query_fragments(file_id, line_number)`,
		`CREATE INDEX IF NOT EXISTS idx_query_fragments_component_name_lower ON query_fragments(LOWER(component_name))`,
		`CREATE INDEX IF NOT EXISTS idx_query_fragments_component_name_trgm ON query_fragments USING GIN (component_name gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_query_fragments_query_text_trgm ON query_fragments USING GIN (query_text gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_include_directives_file_id ON include_directives(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_api_business_objects_file_id ON api_business_objects(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_api_business_objects_name ON api_business_objects(business_object)`,
		`CREATE INDEX IF NOT EXISTS idx_api_contracts_file_id ON api_contracts(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_api_contracts_lower_name_kind ON api_contracts(LOWER(contract_name), LOWER(contract_kind))`,
		`CREATE INDEX IF NOT EXISTS idx_api_contracts_contract_name_trgm ON api_contracts USING GIN (contract_name gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_api_contracts_business_object ON api_contracts(business_object)`,
		`CREATE INDEX IF NOT EXISTS idx_api_contract_params_contract_id ON api_contract_params(contract_id)`,
		`CREATE INDEX IF NOT EXISTS idx_api_contract_tables_contract_id ON api_contract_tables(contract_id)`,
	// LOWER(table_name): lookup владельцев контрактных таблиц по списку имён
	// (FindAPIContractIDsByTableNames) — индексный доступ вместо двух
	// seq-scan за вызов (change spec-mentions-incremental-resolve).
	`CREATE INDEX IF NOT EXISTS idx_api_contract_tables_lower_table_name ON api_contract_tables(LOWER(table_name))`,
		`CREATE INDEX IF NOT EXISTS idx_api_contract_table_fields_table_id ON api_contract_table_fields(contract_table_id)`,
		`CREATE INDEX IF NOT EXISTS idx_api_business_object_params_file_id ON api_business_object_params(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_api_business_object_tables_file_id ON api_business_object_tables(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_api_business_object_table_indexes_table_id ON api_business_object_table_indexes(business_table_id)`,
		`CREATE INDEX IF NOT EXISTS idx_api_business_object_table_indexes_name ON api_business_object_table_indexes(index_name)`,
		`CREATE INDEX IF NOT EXISTS idx_api_business_object_table_index_fields_index_id ON api_business_object_table_index_fields(table_index_id)`,
		`CREATE INDEX IF NOT EXISTS idx_api_macro_invocations_file_id ON api_macro_invocations(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_api_macro_invocations_target_name ON api_macro_invocations(target_name)`,
		`CREATE INDEX IF NOT EXISTS idx_relations_source_type_id ON relations(source_type, source_id)`,
		`CREATE INDEX IF NOT EXISTS idx_relations_target_type_id ON relations(target_type, target_id)`,
		`CREATE INDEX IF NOT EXISTS idx_relations_source_type_relation ON relations(source_type, relation_type, source_id)`,
		`CREATE INDEX IF NOT EXISTS idx_relations_target_type_relation ON relations(target_type, relation_type, target_id)`,
		`CREATE INDEX IF NOT EXISTS idx_relations_relation_type_id ON relations(relation_type, id DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_relations_source_type_relation_id ON relations(source_type, relation_type, id DESC)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_ds_return_codes_code ON ds_return_codes(ret_code)`,
		`CREATE INDEX IF NOT EXISTS idx_memory_tables_table ON memory_tables(LOWER(table_name))`,
		`CREATE INDEX IF NOT EXISTS idx_memory_tables_file_id ON memory_tables(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_reg_table_name_lower ON reg_table_name(LOWER(table_name))`,
		`CREATE INDEX IF NOT EXISTS idx_reg_table_name_file_id ON reg_table_name(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_rti_sessions_parsed_at ON rti_sessions(parsed_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_rti_calls_session_proc ON rti_calls(session_id, procedure)`,
		`CREATE INDEX IF NOT EXISTS idx_rti_calls_session_elapsed ON rti_calls(session_id, elapsed_ms DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_rti_calls_session_retval ON rti_calls(session_id, ret_val) WHERE ret_val IS NOT NULL AND ret_val <> 0`,
		`CREATE INDEX IF NOT EXISTS idx_rti_params_call_id ON rti_params(call_id)`,
		`CREATE INDEX IF NOT EXISTS idx_rti_checkpoints_call_id ON rti_checkpoints(call_id)`,
		`CREATE INDEX IF NOT EXISTS idx_rti_blog_blocks_call_id ON rti_blog_blocks(call_id)`,
		`CREATE INDEX IF NOT EXISTS idx_rti_blog_blocks_session_id ON rti_blog_blocks(session_id)`,
		`CREATE INDEX IF NOT EXISTS idx_rti_blog_tables_call_id ON rti_blog_tables(call_id)`,
		`CREATE INDEX IF NOT EXISTS idx_rti_blog_tables_session_id ON rti_blog_tables(session_id)`,
		`CREATE INDEX IF NOT EXISTS idx_rti_client_events_session_kind ON rti_client_events(session_id, kind)`,
		`CREATE INDEX IF NOT EXISTS idx_rti_client_events_server_call_id ON rti_client_events(server_call_id)`,
		`CREATE INDEX IF NOT EXISTS idx_rti_client_events_session_ts ON rti_client_events(session_id, timestamp)`,
		`CREATE INDEX IF NOT EXISTS idx_rti_calls_session_entertime ON rti_calls(session_id, enter_time)`,
		// Удаление избыточных standalone-индексов, дублируемых составными с session_id
		`DROP INDEX IF EXISTS idx_rti_calls_session_id`,
		`DROP INDEX IF EXISTS idx_rti_calls_procedure`,
		`DROP INDEX IF EXISTS idx_rti_calls_elapsed_ms`,
		`DROP INDEX IF EXISTS idx_rti_calls_parent_id`,
		`CREATE INDEX IF NOT EXISTS idx_trc_sessions_parsed_at ON trc_sessions(parsed_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_trc_events_session_spid_id ON trc_events(session_id, spid, id)`,
		`CREATE INDEX IF NOT EXISTS idx_trc_events_session_proc ON trc_events(session_id, procedure)`,
		`CREATE INDEX IF NOT EXISTS idx_trc_events_session_duration ON trc_events(session_id, duration_ms DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_trc_events_session_parent ON trc_events(session_id, parent_id)`,
		`CREATE INDEX IF NOT EXISTS idx_trc_events_session_error ON trc_events(session_id) WHERE error IS NOT NULL AND error <> 0`,
		`CREATE INDEX IF NOT EXISTS idx_trc_events_session_event_name ON trc_events(session_id, event_name)`,
		// ==== Индексы OpenSpec-артефактов ====
		`CREATE INDEX IF NOT EXISTS idx_spec_configs_product_name ON spec_configs(product_name)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_capabilities_name_lower ON spec_capabilities(LOWER(capability_name))`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_spec_capabilities_config_name_unique ON spec_capabilities(spec_config_id, capability_name)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_capabilities_config ON spec_capabilities(spec_config_id)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_capabilities_parent ON spec_capabilities(parent_id)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_capabilities_file_id ON spec_capabilities(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_requirements_cap ON spec_requirements(capability_id)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_requirements_file_id ON spec_requirements(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_scenarios_req ON spec_scenarios(requirement_id)`,
	// file_id сущностей спек (change spec-mentions-incremental-resolve):
	// выборка источников инкрементальной пост-обработки упоминаний по файлам
	// прогона, разбор spec-файла (FindSpecScenarioIDsByFile) и каскадные
	// удаления при удалении строк files — до индексов seq scan.
	`CREATE INDEX IF NOT EXISTS idx_spec_scenarios_file_id ON spec_scenarios(file_id)`,
	`CREATE INDEX IF NOT EXISTS idx_spec_usecases_file_id ON spec_usecases(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_usecases_config ON spec_usecases(spec_config_id)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_usecase_steps_file_id ON spec_usecase_steps(file_id)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_usecase_steps_uc ON spec_usecase_steps(usecase_id, flow_kind, step_order)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_spec_changes_config_name_unique ON spec_changes(spec_config_id, change_name)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_changes_config_name ON spec_changes(spec_config_id, change_name)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_change_delta_change ON spec_change_delta(change_id)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_code_mentions_name_lower ON spec_code_mentions(LOWER(mention_name))`,
		`CREATE INDEX IF NOT EXISTS idx_spec_code_mentions_source ON spec_code_mentions(source_type, source_id)`,
	// file_id упоминаний: scoped load инкрементальной пост-обработки и
	// каскадное удаление упоминаний при удалении строк files (FK CASCADE) —
	// до индекса обе операции были seq scan по 630K строк (change
	// spec-mentions-incremental-resolve).
	`CREATE INDEX IF NOT EXISTS idx_spec_code_mentions_file_id ON spec_code_mentions(file_id)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_spec_vocab_term ON spec_vocab(generation, term)`,
		`DROP INDEX IF EXISTS idx_spec_embeddings_spec`,
		`CREATE INDEX IF NOT EXISTS idx_spec_embeddings_spec ON spec_embeddings(generation, spec_id, embed_level)`,
		// Индексы desc-LSA публикаций
		`CREATE INDEX IF NOT EXISTS idx_desc_vocab_term ON desc_vocab(generation, term)`,
		`CREATE INDEX IF NOT EXISTS idx_desc_embeddings_entity ON desc_embeddings(generation, entity_type, entity_id)`,
		// Фоновые задачи переобучения LSA: одна активная задача на модель
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_lsa_retrain_jobs_active_model ON lsa_retrain_jobs(model) WHERE status = 'running'`,
		`CREATE INDEX IF NOT EXISTS idx_lsa_retrain_jobs_model_started ON lsa_retrain_jobs(model, started_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_capabilities_fts ON spec_capabilities USING GIN (search_vector)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_requirements_fts ON spec_requirements USING GIN (search_vector)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_scenarios_fts ON spec_scenarios USING GIN (search_vector)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_usecases_fts ON spec_usecases USING GIN (search_vector)`,
		// FTS-векторы описаний процедур и API-контрактов + trgm по описанию
		`CREATE INDEX IF NOT EXISTS idx_sql_procedures_fts ON sql_procedures USING GIN (search_vector)`,
		`CREATE INDEX IF NOT EXISTS idx_api_contracts_fts ON api_contracts USING GIN (search_vector)`,
		`CREATE INDEX IF NOT EXISTS idx_sql_procedures_description_trgm ON sql_procedures USING GIN (description gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_capabilities_related_code_trgm ON spec_capabilities USING GIN (related_code gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_requirements_body_trgm ON spec_requirements USING GIN (body_text gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_scenarios_text_trgm ON spec_scenarios USING GIN ((scenario_name || ' ' || COALESCE(given_text, '') || ' ' || COALESCE(when_text, '') || ' ' || COALESCE(then_text, '')) gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_usecases_text_trgm ON spec_usecases USING GIN ((usecase_name || ' ' || title || ' ' || COALESCE(description, '') || ' ' || COALESCE(actors, '') || ' ' || COALESCE(preconditions, '') || ' ' || COALESCE(postconditions, '') || ' ' || COALESCE(business_value, '') || ' ' || COALESCE(architecture, '') || ' ' || COALESCE(data_schema, '')) gin_trgm_ops)`,
		`CREATE INDEX IF NOT EXISTS idx_spec_code_mentions_name_trgm ON spec_code_mentions USING GIN (mention_name gin_trgm_ops)`,
		// Удаление избыточных standalone-индексов, дублируемых составными с session_id
		`DROP INDEX IF EXISTS idx_trc_events_session_id`,
		`DROP INDEX IF EXISTS idx_trc_events_procedure`,
		`DROP INDEX IF EXISTS idx_trc_events_duration_ms`,
		`DROP INDEX IF EXISTS idx_trc_events_spid`,
		`DROP INDEX IF EXISTS idx_trc_events_event_sequence`,
		// idx_trc_events_session_spid заменён составным idx_trc_events_session_spid_id
		// (session_id, spid, id) для keyset-пагинации по SPID — старый является его префиксом
		`DROP INDEX IF EXISTS idx_trc_events_session_spid`,
		// Удаление избыточных standalone-индексов, дублируемых составными (leftmost-prefix)
		`DROP INDEX IF EXISTS idx_symbols_symbol_name_lower`,
		`DROP INDEX IF EXISTS idx_query_fragments_file_id`,
		`DROP INDEX IF EXISTS idx_rti_client_events_session_id`,
		// Удаление мёртвых индексов (0 сканов по pg_stat_user_indexes)
		`DROP INDEX IF EXISTS idx_api_contracts_name_kind`,
		`DROP INDEX IF EXISTS idx_api_contracts_contract_name_lower`,
		`DROP INDEX IF EXISTS idx_relations_relation_type`,
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire schema init connection: %w", err)
	}
	defer conn.Close()

	// Session-level advisory lock на выделенном соединении — до завершения
	// всего прохода (явный unlock в defer), а не xact-lock внутри
	// транзакции: поблочная миграция таблиц сессий и DDL-транзакция
	// выполняются на этом же соединении и не требуют второго соединения из
	// пула — иначе max_open_conns = 1 приводил к зависанию (code-review
	// speedup-session-load S2). Отмена ctx во время ожидания локов
	// возвращает ошибку; если лок всё же успел взяться, defer его снимет.
	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock(hashtextextended($1, 0))`, schemaInitLockKey); err != nil {
		return fmt.Errorf("acquire schema init lock: %w", err)
	}
	defer func() {
		// context.Background: unlock обязан выполниться и при отменённом ctx.
		if _, err := conn.ExecContext(context.Background(), `SELECT pg_advisory_unlock(hashtextextended($1, 0))`, schemaInitLockKey); err != nil {
			// Соединение с возможно удерживаемым локом нельзя возвращать в пул:
			// помечаем его негодным — database/sql закроет физическое соединение.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()
	// Double-check: пока ожидали блокировку, другой процесс мог выполнить
	// полный проход — тогда завершаемся без повторного DDL. Существование
	// schema_migrations проверяется через to_regclass: прямой SELECT по
	// отсутствующей таблице прервал бы соединение (42P01), и весь
	// последующий DDL игнорировался бы. Две инструкции без транзакции: гонку
	// исключает удерживаемый advisory lock.
	var migTable *string
	if scanErr := conn.QueryRowContext(ctx, `SELECT to_regclass('schema_migrations')::text`).Scan(&migTable); scanErr != nil {
		return fmt.Errorf("schema version double-check: %w", scanErr)
	}
	if migTable != nil {
		var schemaCurrent bool
		if checkErr := conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, CurrentSchemaVersion).Scan(&schemaCurrent); checkErr != nil {
			return fmt.Errorf("schema version double-check: %w", checkErr)
		}
		if schemaCurrent {
			return nil
		}
	}
	// Поблочная миграция таблиц сессий (v15, change speedup-session-load):
	// отдельными транзакциями на том же выделенном соединении — под уже
	// взятым advisory-lock (параллельные инициализации ждут его), но до
	// записи общего маркера версии: отмена на границе таблиц сохраняет
	// переведённые таблицы с их маркерами, повторный запуск продолжает с
	// первой непереведённой, crash между таблицами не даёт ложного fast-path.
	if err := migrateSessionTables(ctx, conn); err != nil {
		return fmt.Errorf("failed to migrate session tables: %w", err)
	}

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin schema initialization transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, stmt := range statements {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("failed to initialize schema: %w", err)
		}
	}
	// files_is_generated_backfill_v1: однократный backfill is_generated для
	// записей, проиндексированных до введения флага. Новые записи получают
	// признак от индексатора при вставке; повторные прогоны — no-op по маркеру,
	// таблица files не сканируется при каждом InitSchema.
	if err := applyMigrationTx(ctx, tx, "files_is_generated_backfill_v1", []string{
		`UPDATE files SET is_generated = TRUE
		 WHERE (rel_path ~* '/UPLOAD/' OR extension = 't01') AND NOT is_generated`,
	}); err != nil {
		return fmt.Errorf("failed to apply migration files_is_generated_backfill_v1: %w", err)
	}
	// symbols_owner_name_backfill_v1: однократный backfill материализованного
	// ключа владельца для записей, проиндексированных до введения колонки.
	// Два type-scoped set-based UPDATE (без self-join symbols и per-row
	// подзапросов): для резолвнутых классов/форм значение семантически равно
	// прежнему runtime-выражению ключа владельца, для нерезолвнутых — ''
	// (имя класса-ссылки не сохранено в индексе и не восстанавливается);
	// строки прочих типов не переписываются — DEFAULT '' уже семантически
	// равен прежнему значению. Предикат owner_name = '' защищает при
	// нештатном повторном применении (потеря/ручной сброс маркера): backfill
	// пишет регистр декларации класса, а индексатор — регистр ссылки (D4.2),
	// перезапись затёрла бы уже материализованные корректные значения и
	// плодила бы лишний WAL. Новые записи получают owner_name от индексатора
	// при вставке; повторные прогоны — no-op по маркеру.
	if err := applyMigrationTx(ctx, tx, "symbols_owner_name_backfill_v1", []string{
		`UPDATE symbols s SET owner_name = COALESCE(pc.class_name, '')
		 FROM pas_methods pm LEFT JOIN pas_classes pc ON pm.class_id = pc.id
		 WHERE s.symbol_type = 'method' AND pm.id = s.entity_id AND s.owner_name = ''`,
		`UPDATE symbols s SET owner_name = COALESCE(df.form_class, '')
		 FROM dfm_components dc JOIN dfm_forms df ON dc.form_id = df.id
		 WHERE s.symbol_type = 'component' AND dc.id = s.entity_id AND s.owner_name = ''`,
	}); err != nil {
		return fmt.Errorf("failed to apply migration symbols_owner_name_backfill_v1: %w", err)
	}
	if err := applyMigrationTx(ctx, tx, "spec_search_vectors_weighted_v1", specSearchVectorUpdateStatements("")); err != nil {
		return fmt.Errorf("failed to apply migration spec_search_vectors_weighted_v1: %w", err)
	}
	// pas_entities_file_id_v1: маркер трассировки применения денормализации
	// file_id на pas_classes/pas_methods/pas_fields — statements находятся
	// в общем списке выше и выполняются на переходах версии схемы
	// (легаси-апгрейды); на актуальной схеме fast-path их пропускает
	if err := applyMigrationTx(ctx, tx, "pas_entities_file_id_v1", nil); err != nil {
		return fmt.Errorf("failed to record migration pas_entities_file_id_v1: %w", err)
	}
	// reg_table_name_backfill_v1: однократный backfill регистраций таблиц
	// продукта (__REG_TABLE_NAME__, DB/ProductTable.sql) из query_fragments —
	// для файлов, проиндексированных до введения таблицы reg_table_name.
	// Допускаются имена в квадратных скобках; полные -- строки вырезаются,
	// как их пропускает парсер; line_number — стартовая строка фрагмента
	// (для однострочных операторов точна, выравнивается при переиндексации).
	// Новые регистрации пишет индексатор при вставке; повторные прогоны —
	// no-op по маркеру.
	if err := applyMigrationTx(ctx, tx, "reg_table_name_backfill_v1", []string{
		`INSERT INTO reg_table_name (file_id, table_name, line_number)
		 SELECT DISTINCT qf.file_id, (m.n)[1], qf.line_number
		 FROM query_fragments qf
		 CROSS JOIN LATERAL regexp_matches(
		   regexp_replace(qf.query_text, '(?m)^[ \t]*--[^\n]*', '', 'g'),
		   '(?i)__REG_TABLE_NAME__\s*\(\s*\[?([A-Za-z_#][A-Za-z0-9_#]*)\]?\s*\)', 'g') AS m(n)
		 WHERE qf.query_text ILIKE '%__REG_TABLE_NAME__%'`,
	}); err != nil {
		return fmt.Errorf("failed to apply migration reg_table_name_backfill_v1: %w", err)
	}
	// sql_table_creators_backfill_v1: однократный backfill создателей таблиц
	// для операторов CREATE [модификаторы] TABLE с schema/db-префиксом имени
	// (dbo.<t>, MIDDLE..<t>) или модификатором (UNLOGGED/TEMP), проиндексированных
	// до исправления регэкспов парсера. Обе формы UNION ALL — копия createTableRe
	// с полной непрозрачной префикс-группой и обязательной отличительной частью
	// (модификатор либо префикс): корректные plain-create не матчатся, дубликаты
	// с существующими строками не создаются; пересечение форм схлопывается
	// DISTINCT; NOT EXISTS — предохранитель от нештатного повторного применения;
	// -- строки вырезаются; line_number — старт фрагмента; symbols зеркалят
	// вставки индексатора (symbol_type='table', entity_type='sql', signature=имя).
	if err := applyMigrationTx(ctx, tx, "sql_table_creators_backfill_v1", []string{
		`WITH ins AS (
		   INSERT INTO sql_tables (file_id, table_name, context, is_temporary, line_number, column_number)
		   SELECT DISTINCT file_id, table_name, 'create', false, line_number, 0
		   FROM (
		     SELECT qf.file_id, (m.n)[1] AS table_name, qf.line_number
		     FROM query_fragments qf
		     CROSS JOIN LATERAL regexp_matches(
		       regexp_replace(qf.query_text, '(?m)^[ \t]*--[^\n]*', '', 'g'),
		       '(?i)create\s+(?:(?:global\s+)?temp(?:orary)?\s+|unlogged\s+)+table\s+(?:[A-Za-z_#][A-Za-z0-9_#]*(?:\s*\.\s*)+)*([A-Za-z_#][A-Za-z0-9_#]*)',
		       'g') AS m(n)
		     UNION ALL
		     SELECT qf.file_id, (m.n)[1], qf.line_number
		     FROM query_fragments qf
		     CROSS JOIN LATERAL regexp_matches(
		       regexp_replace(qf.query_text, '(?m)^[ \t]*--[^\n]*', '', 'g'),
		       '(?i)create\s+(?:(?:global\s+)?temp(?:orary)?\s+|unlogged\s+)*table\s+(?:[A-Za-z_#][A-Za-z0-9_#]*(?:\s*\.\s*)+)+([A-Za-z_#][A-Za-z0-9_#]*)',
		       'g') AS m(n)
		   ) matches
		   WHERE NOT EXISTS (SELECT 1 FROM sql_tables t
		                     WHERE t.file_id = matches.file_id AND t.context = 'create'
		                       AND LOWER(t.table_name) = LOWER(matches.table_name)
		                       AND t.line_number = matches.line_number)
		   RETURNING id, file_id, table_name, line_number
		 )
		 INSERT INTO symbols (file_id, symbol_name, symbol_type, entity_type, entity_id, line_number, signature)
		 SELECT file_id, table_name, 'table', 'sql', id, line_number, table_name FROM ins`,
	}); err != nil {
		return fmt.Errorf("failed to apply migration sql_table_creators_backfill_v1: %w", err)
	}
	// sql_tables_prefix_garbage_cleanup_v1: однократная очистка унаследованного
	// мусора префиксной экстракции имён (dbo./MIDDLE..) из всех таблиц,
	// где он осел до исправления регэкспов. Порядок важен: сначала зависимые
	// рёбра и строки (relations, sql_procedures с её calls_procedure-рёбрами,
	// symbols, sql_columns, sql_column_definitions, sql_index_definitions —
	// поля индексов каскадно по FK table_index_id), затем сами sql_tables-строки.
	// Предикат IN ('dbo','middle') во всех DELETE: реальные таблицы с такими
	// именами в FA отсутствуют, MIDDLE — имя БД из формы db..table; предикат
	// symbols ограничен типами table/procedure — легитимные define MIDDLE и
	// column_definition Middle не затрагиваются. Последний DELETE — кривые
	// alter_add-определения constraint-семьи (до D2) и срезанный noise-word
	// COLUMN (после D2 новых не появляется).
	if err := applyMigrationTx(ctx, tx, "sql_tables_prefix_garbage_cleanup_v1", []string{
		`DELETE FROM relations WHERE
		   (target_type = 'sql_procedure'
		    AND target_id IN (SELECT id FROM sql_procedures WHERE LOWER(proc_name) = 'dbo'))
		   OR (target_type = 'sql_table'
		    AND target_id IN (SELECT id FROM sql_tables WHERE LOWER(table_name) IN ('dbo','middle')))`,
		`DELETE FROM sql_procedures WHERE LOWER(proc_name) = 'dbo'`,
		`DELETE FROM symbols WHERE symbol_type IN ('table','procedure') AND LOWER(symbol_name) IN ('dbo','middle')`,
		`DELETE FROM sql_columns WHERE LOWER(table_name) IN ('dbo','middle')`,
		`DELETE FROM sql_column_definitions WHERE LOWER(table_name) IN ('dbo','middle')`,
		`DELETE FROM sql_index_definitions WHERE LOWER(table_name) IN ('dbo','middle')`,
		`DELETE FROM sql_tables WHERE LOWER(table_name) IN ('dbo','middle')`,
		`DELETE FROM sql_column_definitions WHERE definition_kind = 'alter_add'
		   AND UPPER(column_name) IN ('CONSTRAINT','PRIMARY','FOREIGN','UNIQUE','CHECK','DEFAULT','COLUMN')`,
	}); err != nil {
		return fmt.Errorf("failed to apply migration sql_tables_prefix_garbage_cleanup_v1: %w", err)
	}
	if err := applyMigrationTx(ctx, tx, CurrentSchemaVersion, nil); err != nil {
		return fmt.Errorf("failed to record schema version: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit schema initialization: %w", err)
	}

	return nil
}

func applyMigrationTx(ctx context.Context, tx *sql.Tx, version string, statements []string) error {
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, version).Scan(&exists); err != nil {
		return fmt.Errorf("migration %s check: %w", version, err)
	}
	if exists {
		return nil
	}
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("migration %s statement: %w", version, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, version); err != nil {
		return fmt.Errorf("migration %s record: %w", version, err)
	}
	return nil
}

// InitSchema - deprecated thin wrapper, uses context.Background().
func (db *DB) InitSchema() error {
	return db.InitSchemaCtx(context.Background())
}
