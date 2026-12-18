package store

import "fmt"

// lookupPriority — общий SQL-фрагмент приоритета name-based lookup'ов
// (change spec-mentions-incremental-resolve, design D5): колонки ранга,
// фильтр ярусов scope и ORDER BY внутри DISTINCT ON (name_key). Единственный
// источник истины приоритета — им пользуются и lookup'ы
// (FindLatestSQLProcedureIDsByNames, FindLatestSQLTableIDsByNames,
// lookupEntityIDsByNames), и precise-проверка затронутых источников; контракт
// зафиксирован в требовании «Пост-обработка — резолв упоминаний» спеки
// indexing/openspec-parsing.
//
// Приоритет кандидата: не-генерируемый источник → совпадение ветки scope →
// совпадение продукта scope → default-ветка продукта → больший id. Фильтр
// ярусов при заданном продукте scope: ветка scope, default-ветка продукта
// scope, прочие продукты; копии того же продукта в остальных ветках
// кандидатами не являются. Нулевой продукт scope фильтр не ограничивает.
type lookupPriority struct {
	// Cols — выражения колонок ранга (через алиасы файла/линии и выражения
	// продукта/ветки scope): not_generated, branch_match, product_match,
	// default_branch — для SELECT-списка подзапроса lookup'а.
	Cols string
	// Filter — фильтр ярусов scope для таблицы сущности с алиасом файла
	// fileAlias и линии branchAlias.
	Filter string
	// Order — ORDER BY (после name_key) для DISTINCT ON lookup'а.
	Order string
}

// buildLookupPriority строит фрагмент для алиаса файла fileAlias (f), алиаса
// линии branchAlias (br, LEFT JOIN ds_products_branch) и выражений
// продукта/ветки scope (параметры lookup'а $2/$3 либо колонки scope
// упоминания в precise-проверке).
func buildLookupPriority(fileAlias, branchAlias, productExpr, branchExpr string) lookupPriority {
	notGenerated := fmt.Sprintf("(NOT %s.is_generated)", fileAlias)
	branchMatch := fmt.Sprintf("COALESCE(%s.ds_product_branch_id = %s, FALSE)", fileAlias, branchExpr)
	productMatch := fmt.Sprintf("COALESCE(%s.ds_product_id = %s, FALSE)", fileAlias, productExpr)
	defaultBranch := fmt.Sprintf("COALESCE(%s.is_default, FALSE)", branchAlias)
	return lookupPriority{
		Cols: fmt.Sprintf("%s AS not_generated, %s AS branch_match, %s AS product_match, %s AS default_branch",
			notGenerated, branchMatch, productMatch, defaultBranch),
		Filter: fmt.Sprintf(
			"((%s <> 0 AND %s.ds_product_branch_id = %s)"+
				" OR (%s.ds_product_id = %s AND (%s.id IS NULL OR %s.is_default))"+
				" OR (%s = 0 OR COALESCE(%s.ds_product_id, 0) <> %s))",
			branchExpr, fileAlias, branchExpr,
			fileAlias, productExpr, branchAlias, branchAlias,
			productExpr, fileAlias, productExpr),
		Order: "not_generated DESC, branch_match DESC, product_match DESC, default_branch DESC, id DESC",
	}
}

// tuple — выражение кортежа ранга для построчного (lexicographic) сравнения
// в precise-проверке: rank(кандидат) > rank(победитель). idExpr — id
// сущности (последний, детерминированный tie-break).
func (p lookupPriority) tuple(fileAlias, branchAlias, productExpr, branchExpr, idExpr string) string {
	return fmt.Sprintf(
		"ROW((NOT %s.is_generated), COALESCE(%s.ds_product_branch_id = %s, FALSE), COALESCE(%s.ds_product_id = %s, FALSE), COALESCE(%s.is_default, FALSE), %s)",
		fileAlias, fileAlias, branchExpr, fileAlias, productExpr, branchAlias, idExpr,
	)
}
