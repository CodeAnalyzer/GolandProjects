package indexer

import "fmt"

// WalkScopeKind — режим перечисления файлов прогона update.
type WalkScopeKind string

const (
	// WalkScopeFull — полный обход identity-корня (root_path конфигурации).
	WalkScopeFull WalkScopeKind = "full"
	// WalkScopeDir — обход каталога -p внутри identity-корня.
	WalkScopeDir WalkScopeKind = "dir"
	// WalkScopeFiles — перечисление по списку путей --files.
	WalkScopeFiles WalkScopeKind = "files"
)

// WalkScope — walk-скоуп прогона update: что перечисляем, чьё предыдущее
// состояние загружаем и чьи отсутствующие пути удаляем. Identity-корень
// (cfg.RootPath) передаётся отдельно от скоупа: rel_path, discovery
// источников, backfill привязок и scan_runs.root_path всегда считаются от
// identity-корня, независимо от скоупа (change update-files-batch, D1).
type WalkScope struct {
	Kind WalkScopeKind
	// Dir — каталог обхода (флаг -p): канонизированный (заякоренной
	// канонизацией от identity-корня) абсолютный путь. Только Kind=dir.
	Dir string
	// RawPaths — пути из списка --files как записаны; резолв и канонизация
	// выполняются в прогоне (pre-step до lookup). Только Kind=files.
	RawPaths []string
}

// FullWalkScope — полный скоуп: весь identity-корень.
func FullWalkScope() WalkScope {
	return WalkScope{Kind: WalkScopeFull}
}

// DirWalkScope — каталожный скоуп: обход dir, rel_path от identity-корня.
func DirWalkScope(dir string) WalkScope {
	return WalkScope{Kind: WalkScopeDir, Dir: dir}
}

// FilesWalkScope — пакетный скоуп: перечисление по списку путей.
func FilesWalkScope(rawPaths []string) WalkScope {
	return WalkScope{Kind: WalkScopeFiles, RawPaths: rawPaths}
}

// String — форма для баннера прогона: full | dir:<path> | files:<count>.
func (s WalkScope) String() string {
	switch s.Kind {
	case WalkScopeDir:
		return fmt.Sprintf("dir:%s", s.Dir)
	case WalkScopeFiles:
		return fmt.Sprintf("files:%d", len(s.RawPaths))
	default:
		return string(WalkScopeFull)
	}
}
