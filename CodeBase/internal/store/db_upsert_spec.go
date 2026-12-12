package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/codebase/internal/model"
)

// Протокол блокировок записи spec-сущностей (design change
// spec-advisory-convoy-cleanup, D1–D4, D1′, D1″).
//
// Advisory-лок строки-контейнера `spec-config/<configID>/<capability_name>`
// берёт только путь промаха GetOrCreateSpecCapabilityContainer — и держит
// его короткая транзакция на отдельном соединении пула (D1′): создатель
// фиксирует строку-скелет сразу и лок отпускает, остальным файлам поддерева
// строка видна без ожидания COMMIT создателя. Ключ лока — уникальный ключ
// строки (spec_config_id, capability_name): соперничают за него только
// создатели одной и той же строки. Создатели разных строк конфигурации друг
// от друга не зависят — остановка одного (I/O) не выстраивает очередь из
// остальных. В fallback (нет свободного соединения, FK на незафиксированную
// строку) разрешение идёт прежним путём — в транзакции вызывающего файла,
// ключ строки до её COMMIT; после первого fallback повторные промахи той же
// конфигурации идут в транзакцию напрямую (specConfigLocks): автономная
// попытка на втором соединении ждала бы COMMIT самой файловой транзакции —
// на FK-проверке её незафиксированных строк или на ключе уже созданной ею
// строки, — самоожидание без цикла, невидимое для детектора дедлоков.
// Остальные записи идут без advisory-лока: строка capability и строка change
// уникальны по (spec_config_id, имя), конфликт возможен только для дублей
// slug'а/change в разных ветках одного корня — таких писателей сериализует
// СУБД ожиданием на уникальном индексе до COMMIT создателя.
//
// Дедлок исключён порядком строковых блокировок «родитель прежде потомок»
// (D2.1): UpsertSpecCapability до блокировки своей строки берёт FOR KEY
// SHARE строки-родителя, путь контейнера идёт по той же цепочке предков
// сверху вниз; advisory-ключи строк берутся в том же порядке (у разных
// цепочек общие префиксы идут в одном порядке), короткая транзакция берёт
// ровно один ключ. Протокол не зависит от силы лока, которую ON CONFLICT DO
// UPDATE берёт на конкретной версии сервера.

// containerCommitConnTimeout — бюджет ожидания свободного соединения пула
// под короткую транзакцию разрешения контейнера (D1′). Файловые транзакции
// удерживают до parallel соединений, автономной нужно ещё одно; если за
// бюджет соединение не досталось, разрешение уходит в fallback.
const containerCommitConnTimeout = 2 * time.Second

// specStatementRunner — исполнитель statements сериализованного разрешения
// контейнера: короткая транзакция (D1′) либо, в fallback, транзакция
// вызывающего файла / сам пул.
type specStatementRunner interface {
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row
}

// GetOrCreateSpecCapabilityContainer возвращает id контейнера
// capability-предка slug'а, создавая его при отсутствии.
func (db *DB) GetOrCreateSpecCapabilityContainer(ctx context.Context, configID, productID, parentID int64, name string) (int64, error) {
	// Чтение без лока (D1): существующая «полная» строка возвращается как
	// есть. Неполная — та, у которой parent_id IS NULL, хотя родитель задан,
	// или ds_product_id IS NULL, хотя продукт известен: ровно случаи, когда
	// DO UPDATE с COALESCE что-то менял бы.
	safeName := sanitizeUTF8String(name)
	var (
		id        int64
		dbParent  sql.NullInt64
		dbProduct sql.NullInt64
	)
	err := db.QueryRowContext(ctx, `
		SELECT id, parent_id, ds_product_id
		FROM spec_capabilities
		WHERE spec_config_id = $1 AND capability_name = $2
	`, configID, safeName).Scan(&id, &dbParent, &dbProduct)
	if err == nil {
		needsParent := !dbParent.Valid && parentID > 0
		needsProduct := !dbProduct.Valid && productID > 0
		if !needsParent && !needsProduct {
			return id, nil
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("get or create spec capability container %q: %w", name, err)
	}

	// Промах: короткая транзакция с немедленной фиксацией (D1′). Создатели
	// одной строки сериализуются advisory-ключом этой строки, а не строковой
	// блокировкой, конфликтующей с блокировками FK/индексов конкурентных
	// вставок; COMMIT короткой транзакции делает строку видимой всем — файлы
	// поддерева, обработанные после, идут путём чтения без лока.
	//
	// Автономная попытка не предпринимается, если файловая транзакция уже
	// разрешала промахи этой конфигурации в себе (после fallback): второе
	// соединение ждало бы COMMIT самой boundTx — на FK-проверке её
	// незафиксированных строк или на ключе уже созданной ею строки, —
	// самоожидание без цикла, невидимое для детектора дедлоков сервера.
	_, lockHeld := db.specConfigLocks[configID]
	if !lockHeld {
		// Замер автономной попытки — одним внешним таймером: её statements
		// идут через соединение короткой транзакции мимо хуков профиля.
		// Statements fallback учитываются хуками db.ExecContext /
		// db.QueryRowContext как обычные statements файла; внешний таймер
		// на fallback не распространяется — иначе одни и те же интервалы
		// попали бы в exec_ns дважды.
		start := time.Now()
		committedID, commitErr := db.commitSpecCapabilityContainer(ctx, configID, productID, parentID, safeName)
		if db.prof != nil {
			db.prof.addExec(time.Since(start))
		}
		if commitErr == nil {
			return committedID, nil
		}
	}

	// Fallback (D1′): автономная попытка не удалась — нет свободного
	// соединения за бюджет, FK ссылается на строку, созданную в ещё не
	// зафиксированной транзакции вызывающего файла (например, spec_configs
	// первого файла ключа), отменён контекст. Разрешение выполняется прежним
	// путём — в файловой транзакции (ключ строки до её COMMIT; повторный
	// захват того же ключа в транзакции безвреден); вне файловой транзакции
	// statements идут напрямую. Ошибка автономной попытки наружу не
	// отдаётся: здесь возвращается либо успех, либо собственная ошибка того
	// же SQL (FK-ошибка автономной попытки не сигналит isSpecConfigError).
	id, err = upsertSpecCapabilityContainerLocked(ctx, db, configID, productID, parentID, safeName)
	if err == nil && db.boundTx != nil && !lockHeld {
		// Конфигурация помечается: её строки уже создаются в этой
		// транзакции, повторные промахи идут сюда без автономной попытки.
		if db.specConfigLocks == nil {
			db.specConfigLocks = make(map[int64]struct{})
		}
		db.specConfigLocks[configID] = struct{}{}
	}
	return id, err
}

// commitSpecCapabilityContainer разрешает контейнер в короткой транзакции на
// другом соединении пула и сразу фиксирует его (D1′). Ошибка означает
// «попытка не удалась» и интерпретируется вызывающим как команда fallback.
func (db *DB) commitSpecCapabilityContainer(ctx context.Context, configID, productID, parentID int64, name string) (id int64, err error) {
	acquireCtx, cancelAcquire := context.WithTimeout(ctx, containerCommitConnTimeout)
	conn, err := db.DB.Conn(acquireCtx)
	cancelAcquire()
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
			return
		}
		err = tx.Commit()
	}()
	return upsertSpecCapabilityContainerLocked(ctx, tx, configID, productID, parentID, name)
}

// upsertSpecCapabilityContainerLocked выполняет сериализованное разрешение
// «создать-или-взять»: advisory-лок ключа строки контейнера, затем upsert
// этой строки; возвращает её id.
func upsertSpecCapabilityContainerLocked(ctx context.Context, run specStatementRunner, configID, productID, parentID int64, name string) (int64, error) {
	// Ключ лока повторяет уникальный ключ строки: конкурируют только
	// создатели одной и той же строки.
	if _, err := run.ExecContext(ctx, `
		SELECT pg_advisory_xact_lock(hashtextextended($1, 0))
	`, fmt.Sprintf("spec-config/%d/%s", configID, name)); err != nil {
		return 0, fmt.Errorf("lock spec capability container %q: %w", name, err)
	}
	var id int64
	err := run.QueryRowContext(ctx, `
		INSERT INTO spec_capabilities
			(file_id, spec_config_id, ds_product_id, parent_id, capability_name)
		VALUES ((SELECT file_id FROM spec_configs WHERE id = $1), $1, $2, $3, $4)
		ON CONFLICT (spec_config_id, capability_name) DO UPDATE SET
			parent_id = COALESCE(spec_capabilities.parent_id, EXCLUDED.parent_id),
			ds_product_id = COALESCE(spec_capabilities.ds_product_id, EXCLUDED.ds_product_id)
		RETURNING id
	`, configID, NullableInt64(productID), NullableInt64(parentID), name).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("get or create spec capability container %q: %w", name, err)
	}
	return id, nil
}

func (db *DB) SetSpecCapabilityParent(ctx context.Context, capabilityID, parentID int64) error {
	if _, err := db.ExecContext(ctx, `UPDATE spec_capabilities SET parent_id = $2 WHERE id = $1`, capabilityID, NullableInt64(parentID)); err != nil {
		return fmt.Errorf("set spec capability parent: %w", err)
	}
	return nil
}

// UpsertSpecCapability записывает строку capability файла-владельца
// (file_id, атрибуты) и сбрасывает search_vector. После D1″ строка-скелет
// листа уже существует (создана короткой транзакцией разрешения) — upsert
// выполняет DO UPDATE видимой строки и записывает атрибуты файла.
func (db *DB) UpsertSpecCapability(ctx context.Context, capability *model.SpecCapability) (int64, error) {
	// Порядок «родитель прежде потомок» (D2.1): FOR KEY SHARE родителя
	// берётся до блокировки своей строки — той же блокировкой, которую
	// потребует FK-проверка parent_id. Отсутствие строки родителя — не
	// ошибка: upsert завершится прежней FK-ошибкой 23503.
	if capability.ParentID > 0 {
		if _, err := db.ExecContext(ctx, `
			SELECT id FROM spec_capabilities WHERE id = $1 FOR KEY SHARE
		`, capability.ParentID); err != nil {
			return 0, fmt.Errorf("lock spec capability parent for %q: %w", capability.CapabilityName, err)
		}
	}
	var id int64
	err := db.QueryRowContext(ctx, `
		INSERT INTO spec_capabilities
			(file_id, spec_config_id, ds_product_id, parent_id, capability_name,
			 title, purpose, notes, related_code, line_start, line_end,
			 api_total, api_covered, code_total, code_listed)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
		ON CONFLICT (spec_config_id, capability_name) DO UPDATE SET
			file_id = EXCLUDED.file_id,
			ds_product_id = EXCLUDED.ds_product_id,
			parent_id = EXCLUDED.parent_id,
			title = EXCLUDED.title,
			purpose = EXCLUDED.purpose,
			notes = EXCLUDED.notes,
			related_code = EXCLUDED.related_code,
			line_start = EXCLUDED.line_start,
			line_end = EXCLUDED.line_end,
			api_total = EXCLUDED.api_total,
			api_covered = EXCLUDED.api_covered,
			code_total = EXCLUDED.code_total,
			code_listed = EXCLUDED.code_listed,
			search_vector = NULL
		RETURNING id
	`, capability.FileID, capability.SpecConfigID, NullableInt64(capability.DsProductID), NullableInt64(capability.ParentID),
		sanitizeUTF8String(capability.CapabilityName), sanitizeUTF8String(capability.Title), NullableString(capability.Purpose),
		NullableString(capability.Notes), NullableString(capability.RelatedCode), capability.LineStart, capability.LineEnd,
		nullableIntPtr(capability.ApiTotal), nullableIntPtr(capability.ApiCovered), nullableIntPtr(capability.CodeTotal), nullableIntPtr(capability.CodeListed)).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("upsert spec capability %q: %w", capability.CapabilityName, err)
	}
	return id, nil
}

// UpsertSpecChange возвращает id строки change, создавая её при
// отсутствии; для авторитетного файла (proposal.md) обновляет
// file_id/status/dir_path.
func (db *DB) UpsertSpecChange(ctx context.Context, change *model.SpecChange, authoritative bool) (int64, error) {
	var id int64
	err := db.withCopyInTxCtx(ctx, func(tx *sql.Tx) error {
		// Проверка существования конфигурации — контракт инвалидации кеша
		// (isSpecConfigError: «spec_config … does not exist»).
		var cfgExists bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM spec_configs WHERE id = $1)`, change.SpecConfigID).Scan(&cfgExists); err != nil {
			return fmt.Errorf("verify spec_config in tx: %w", err)
		}
		if !cfgExists {
			return fmt.Errorf("spec_config %d does not exist in tx (fileID=%d, change=%q)", change.SpecConfigID, change.FileID, change.ChangeName)
		}
		name := sanitizeUTF8String(change.ChangeName)

		// DO NOTHING: при конфликте (в том числе с незафиксированным
		// создателем — ожидание на уникальном индексе) строка не возвращается.
		insertErr := tx.QueryRowContext(ctx, `
			INSERT INTO spec_changes (file_id, spec_config_id, change_name, status, dir_path)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (spec_config_id, change_name) DO NOTHING
			RETURNING id
		`, change.FileID, change.SpecConfigID, name, sanitizeUTF8String(change.Status), sanitizeUTF8String(change.DirPath)).Scan(&id)
		switch {
		case insertErr == nil:
			// строка создана этим вызовом — атрибуты уже её собственные
			return nil
		case !errors.Is(insertErr, sql.ErrNoRows):
			return fmt.Errorf("create spec change: %w", insertErr)
		}

		// Конфликт: строка существует либо её создатель только что зафиксировался.
		err := tx.QueryRowContext(ctx, `
			SELECT id FROM spec_changes
			WHERE spec_config_id = $1 AND change_name = $2
			ORDER BY id DESC LIMIT 1
		`, change.SpecConfigID, name).Scan(&id)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			// В walk удалений нет: строка исчезла между DO NOTHING и чтением —
			// change/конфигурация удалены внешне. Нулевой id молча вывел бы
			// файл из состава change, поэтому ошибка файла.
			return fmt.Errorf("spec change %d/%q vanished after conflict (fileID=%d)", change.SpecConfigID, change.ChangeName, change.FileID)
		case err != nil:
			return fmt.Errorf("find spec change for upsert: %w", err)
		}
		if authoritative {
			if _, err := tx.ExecContext(ctx, `
				UPDATE spec_changes
				SET file_id = $2, status = $3, dir_path = $4, search_vector = NULL
				WHERE id = $1
			`, id, change.FileID, sanitizeUTF8String(change.Status), sanitizeUTF8String(change.DirPath)); err != nil {
				return fmt.Errorf("update spec change: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return id, nil
}
