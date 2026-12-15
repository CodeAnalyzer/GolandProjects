package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/codebase/internal/model"
	"github.com/lib/pq"
)

// LoadAllSpecCapabilitiesForLSA загружает все capability с текстом для LSA.
// Возвращает слайс документов (id + текст: title + purpose + notes).
func (db *DB) LoadAllSpecCapabilitiesForLSA(ctx context.Context) ([]model.SpecCapability, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT id, title, purpose, notes
		FROM spec_capabilities
		ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("LoadAllSpecCapabilitiesForLSA: %w", err)
	}
	defer rows.Close()

	var result []model.SpecCapability
	for rows.Next() {
		var c model.SpecCapability
		var purpose, notes sql.NullString
		if err := rows.Scan(&c.ID, &c.Title, &purpose, &notes); err != nil {
			return nil, fmt.Errorf("LoadAllSpecCapabilitiesForLSA scan: %w", err)
		}
		c.Purpose = purpose.String
		c.Notes = notes.String
		result = append(result, c)
	}
	return result, rows.Err()
}

// docCopyPrioritySQL — общий приоритет выбора актуальной копии документа
// при мультиветочной индексации (используется корпусами spec-LSA и
// desc-LSA, см. LoadAllSpecCapabilitiesWithReqsForLSA и
// LoadDescriptionsForLSA): копия из default-ветки файла предпочтительнее
// остальных (b подключается LEFT JOIN files → ds_products_branch),
// при равенстве — более свежая (id DESC). Требование «LSA-корпус при
// мультиветочной индексации».
const docCopyPrioritySQL = `COALESCE(b.is_default, FALSE)`

// LoadAllSpecCapabilitiesWithReqsForLSA загружает все capability с агрегированным текстом
// требований и сценариев (LSAText) для обучения LSA. Агрегация детерминирована:
// string_agg с ORDER BY, NULL-поля пропускаются через concat_ws, текст требования
// предшествует сценариям этого же требования (interleave по req_order).
// При мультиветочной индексации каждая capability (продукт, имя) даёт один
// документ: копия из default-ветки, иначе самая свежая — корпус не
// раздувается параллельными ветками.
func (db *DB) LoadAllSpecCapabilitiesWithReqsForLSA(ctx context.Context) ([]model.SpecCapability, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT id, title, purpose, notes, lsatext FROM (
			SELECT DISTINCT ON (COALESCE(c.ds_product_id, 0), c.capability_name)
				c.id, c.title, c.purpose, c.notes,
				COALESCE((
				    SELECT string_agg(t.part, ' ' ORDER BY t.ord1, t.ord2, t.ord3, t.id)
				    FROM (
				        SELECT req.req_order AS ord1, 0 AS ord2, 0 AS ord3, req.id AS id,
				               concat_ws(' ', req.requirement_name, req.body_text) AS part
				        FROM spec_requirements req
				        WHERE req.capability_id = c.id
				        UNION ALL
				        SELECT req.req_order, 1, s.scn_order, s.id,
				               concat_ws(' ', s.scenario_name, s.given_text, s.when_text, s.then_text)
				        FROM spec_scenarios s
				        JOIN spec_requirements req ON req.id = s.requirement_id
				        WHERE req.capability_id = c.id
				    ) t
				), '') AS lsatext,
				`+docCopyPrioritySQL+` AS priority
			FROM spec_capabilities c
			LEFT JOIN files f ON f.id = c.file_id
			LEFT JOIN ds_products_branch b ON b.id = f.ds_product_branch_id
			ORDER BY COALESCE(c.ds_product_id, 0), c.capability_name, `+docCopyPrioritySQL+` DESC, c.id DESC
		) picked
		ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("LoadAllSpecCapabilitiesWithReqsForLSA: %w", err)
	}
	defer rows.Close()

	var result []model.SpecCapability
	for rows.Next() {
		var c model.SpecCapability
		var purpose, notes sql.NullString
		var lsatext string
		if err := rows.Scan(&c.ID, &c.Title, &purpose, &notes, &lsatext); err != nil {
			return nil, fmt.Errorf("LoadAllSpecCapabilitiesWithReqsForLSA scan: %w", err)
		}
		c.Purpose = purpose.String
		c.Notes = notes.String
		c.LSAText = lsatext
		result = append(result, c)
	}
	return result, rows.Err()
}

// CountSpecCapabilities возвращает количество capability в БД.
func (db *DB) CountSpecCapabilities(ctx context.Context) (int, error) {
	var count int
	err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM spec_capabilities`).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("CountSpecCapabilities: %w", err)
	}
	return count, nil
}

func publishSpecLSAGenerationTx(ctx context.Context, tx *sql.Tx, generation string, terms []model.SpecVocabTerm, embeddings []model.SpecEmbedding) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM spec_vocab WHERE generation = $1`, generation); err != nil {
		return fmt.Errorf("PublishSpecLSAGeneration delete vocab: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM spec_embeddings WHERE generation = $1`, generation); err != nil {
		return fmt.Errorf("PublishSpecLSAGeneration delete embeddings: %w", err)
	}

	vocabStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO spec_vocab (generation, term, doc_freq, idf)
		VALUES ($1, $2, $3, $4)`)
	if err != nil {
		return fmt.Errorf("PublishSpecLSAGeneration prepare vocab: %w", err)
	}
	for _, term := range terms {
		if _, err := vocabStmt.ExecContext(ctx, generation, term.Term, term.DocFreq, term.IDF); err != nil {
			_ = vocabStmt.Close()
			return fmt.Errorf("PublishSpecLSAGeneration insert vocab: %w", err)
		}
	}
	if err := vocabStmt.Close(); err != nil {
		return fmt.Errorf("PublishSpecLSAGeneration close vocab: %w", err)
	}

	embeddingStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO spec_embeddings (generation, spec_id, embed_level, embed_text, embedding, embed_method, embed_dim)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`)
	if err != nil {
		return fmt.Errorf("PublishSpecLSAGeneration prepare embeddings: %w", err)
	}
	for _, embedding := range embeddings {
		if _, err := embeddingStmt.ExecContext(ctx, generation, embedding.SpecID, embedding.EmbedLevel,
			embedding.EmbedText, pq.Array(embedding.Embedding), embedding.EmbedMethod, embedding.EmbedDim); err != nil {
			_ = embeddingStmt.Close()
			return fmt.Errorf("PublishSpecLSAGeneration insert embeddings: %w", err)
		}
	}
	if err := embeddingStmt.Close(); err != nil {
		return fmt.Errorf("PublishSpecLSAGeneration close embeddings: %w", err)
	}
	return nil
}

func (db *DB) PublishSpecLSAGeneration(ctx context.Context, generation string, terms []model.SpecVocabTerm, embeddings []model.SpecEmbedding) error {
	generation = strings.TrimSpace(generation)
	if generation == "" {
		return fmt.Errorf("PublishSpecLSAGeneration: generation must not be empty")
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("PublishSpecLSAGeneration begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := publishSpecLSAGenerationTx(ctx, tx, generation, terms, embeddings); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("PublishSpecLSAGeneration commit: %w", err)
	}
	return nil
}

// PublishSpecLSAGenerationForJob публикует поколение spec-LSA в транзакции
// с удержанием строки фоновой задачи (FOR UPDATE): отмена до блокировки
// запрещает публикацию (claimed=false), отмена после — проигрывает публикации.
func (db *DB) PublishSpecLSAGenerationForJob(ctx context.Context, jobID int64, generation string, terms []model.SpecVocabTerm, embeddings []model.SpecEmbedding) (bool, error) {
	return db.publishLSAGenerationForJob(ctx, jobID, generation, func(tx *sql.Tx) error {
		return publishSpecLSAGenerationTx(ctx, tx, generation, terms, embeddings)
	})
}

func (db *DB) HasSpecLSAGeneration(ctx context.Context, generation string) (bool, error) {
	generation = strings.TrimSpace(generation)
	if generation == "" {
		return false, fmt.Errorf("HasSpecLSAGeneration: generation must not be empty")
	}
	var exists bool
	if err := db.QueryRowContext(ctx, `
		SELECT EXISTS(SELECT 1 FROM spec_embeddings WHERE generation = $1)`, generation).Scan(&exists); err != nil {
		return false, fmt.Errorf("HasSpecLSAGeneration: %w", err)
	}
	return exists, nil
}

func (db *DB) DeleteSpecLSAGenerationsExcept(ctx context.Context, current, previous string) error {
	current = strings.TrimSpace(current)
	previous = strings.TrimSpace(previous)
	if current == "" {
		return fmt.Errorf("DeleteSpecLSAGenerationsExcept: current generation must not be empty")
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("DeleteSpecLSAGenerationsExcept begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	keepPrevious := previous != ""
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM spec_vocab
		WHERE generation <> $1 AND ($2 = FALSE OR generation <> $3)`, current, keepPrevious, previous); err != nil {
		return fmt.Errorf("DeleteSpecLSAGenerationsExcept delete vocab: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM spec_embeddings
		WHERE generation <> $1 AND ($2 = FALSE OR generation <> $3)`, current, keepPrevious, previous); err != nil {
		return fmt.Errorf("DeleteSpecLSAGenerationsExcept delete embeddings: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("DeleteSpecLSAGenerationsExcept commit: %w", err)
	}
	return nil
}

func publishDescLSAGenerationTx(ctx context.Context, tx *sql.Tx, generation string, terms []model.SpecVocabTerm, embeddings []model.DescEmbedding) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM desc_vocab WHERE generation = $1`, generation); err != nil {
		return fmt.Errorf("PublishDescLSAGeneration delete vocab: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM desc_embeddings WHERE generation = $1`, generation); err != nil {
		return fmt.Errorf("PublishDescLSAGeneration delete embeddings: %w", err)
	}

	vocabStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO desc_vocab (generation, term, doc_freq, idf)
		VALUES ($1, $2, $3, $4)`)
	if err != nil {
		return fmt.Errorf("PublishDescLSAGeneration prepare vocab: %w", err)
	}
	for _, term := range terms {
		if _, err := vocabStmt.ExecContext(ctx, generation, term.Term, term.DocFreq, term.IDF); err != nil {
			_ = vocabStmt.Close()
			return fmt.Errorf("PublishDescLSAGeneration insert vocab: %w", err)
		}
	}
	if err := vocabStmt.Close(); err != nil {
		return fmt.Errorf("PublishDescLSAGeneration close vocab: %w", err)
	}

	embeddingStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO desc_embeddings (generation, entity_type, entity_id, embed_text, embedding, embed_method, embed_dim)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`)
	if err != nil {
		return fmt.Errorf("PublishDescLSAGeneration prepare embeddings: %w", err)
	}
	for _, embedding := range embeddings {
		if _, err := embeddingStmt.ExecContext(ctx, generation, embedding.EntityType, embedding.EntityID,
			embedding.EmbedText, pq.Array(embedding.Embedding), embedding.EmbedMethod, embedding.EmbedDim); err != nil {
			_ = embeddingStmt.Close()
			return fmt.Errorf("PublishDescLSAGeneration insert embeddings: %w", err)
		}
	}
	if err := embeddingStmt.Close(); err != nil {
		return fmt.Errorf("PublishDescLSAGeneration close embeddings: %w", err)
	}
	return nil
}

// PublishDescLSAGeneration транзакционно публикует поколение desc-LSA
// (корпус описаний процедур и контрактов): удаление поколения + вставка
// vocab/embeddings атомарны.
func (db *DB) PublishDescLSAGeneration(ctx context.Context, generation string, terms []model.SpecVocabTerm, embeddings []model.DescEmbedding) error {
	generation = strings.TrimSpace(generation)
	if generation == "" {
		return fmt.Errorf("PublishDescLSAGeneration: generation must not be empty")
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("PublishDescLSAGeneration begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := publishDescLSAGenerationTx(ctx, tx, generation, terms, embeddings); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("PublishDescLSAGeneration commit: %w", err)
	}
	return nil
}

// PublishDescLSAGenerationForJob публикует поколение desc-LSA в транзакции
// с удержанием строки фоновой задачи (FOR UPDATE): см. PublishSpecLSAGenerationForJob.
func (db *DB) PublishDescLSAGenerationForJob(ctx context.Context, jobID int64, generation string, terms []model.SpecVocabTerm, embeddings []model.DescEmbedding) (bool, error) {
	return db.publishLSAGenerationForJob(ctx, jobID, generation, func(tx *sql.Tx) error {
		return publishDescLSAGenerationTx(ctx, tx, generation, terms, embeddings)
	})
}

// HasDescLSAGeneration проверяет наличие опубликованных эмбеддингов поколения.
func (db *DB) HasDescLSAGeneration(ctx context.Context, generation string) (bool, error) {
	generation = strings.TrimSpace(generation)
	if generation == "" {
		return false, fmt.Errorf("HasDescLSAGeneration: generation must not be empty")
	}
	var exists bool
	if err := db.QueryRowContext(ctx, `
		SELECT EXISTS(SELECT 1 FROM desc_embeddings WHERE generation = $1)`, generation).Scan(&exists); err != nil {
		return false, fmt.Errorf("HasDescLSAGeneration: %w", err)
	}
	return exists, nil
}

// DeleteDescLSAGenerationsExcept удаляет все поколения, кроме текущего и
// (опционально) предыдущего — ротация после успешной публикации.
func (db *DB) DeleteDescLSAGenerationsExcept(ctx context.Context, current, previous string) error {
	current = strings.TrimSpace(current)
	previous = strings.TrimSpace(previous)
	if current == "" {
		return fmt.Errorf("DeleteDescLSAGenerationsExcept: current generation must not be empty")
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("DeleteDescLSAGenerationsExcept begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	keepPrevious := previous != ""
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM desc_vocab
		WHERE generation <> $1 AND ($2 = FALSE OR generation <> $3)`, current, keepPrevious, previous); err != nil {
		return fmt.Errorf("DeleteDescLSAGenerationsExcept delete vocab: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM desc_embeddings
		WHERE generation <> $1 AND ($2 = FALSE OR generation <> $3)`, current, keepPrevious, previous); err != nil {
		return fmt.Errorf("DeleteDescLSAGenerationsExcept delete embeddings: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("DeleteDescLSAGenerationsExcept commit: %w", err)
	}
	return nil
}
