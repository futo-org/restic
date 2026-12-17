package main

import (
	"encoding/json"
	"path/filepath"

	"github.com/restic/restic/internal/archiver"
	"github.com/restic/restic/internal/debug"
	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/filter"
	"github.com/restic/restic/internal/fs"
	"github.com/restic/restic/internal/repository"
)

// rejectResticCache returns a RejectByNameFunc that rejects the restic cache
// directory (if set).
func rejectResticCache(repo *repository.Repository) (archiver.RejectByNameFunc, error) {
	if repo.Cache() == nil {
		return func(string) bool {
			return false
		}, nil
	}
	cacheBase := repo.Cache().BaseDir()

	if cacheBase == "" {
		return nil, errors.New("cacheBase is empty string")
	}

	return func(item string) bool {
		if fs.HasPathPrefix(cacheBase, item) {
			debug.Log("rejecting restic cache directory %v", item)
			return true
		}

		return false
	}, nil
}

type globScope struct {
	Paths    []string `json:"paths"`
	Patterns []string `json:"patterns"`
}

// rejectByScopedGlob rejects paths excluded by every scope containing them,
// while allowing traversal to nested import roots. Scopes are given as JSON.
func rejectByScopedGlob(specs []string) (archiver.RejectByNameFunc, error) {
	type compiledScope struct {
		paths []string
		globs []filter.Glob
	}

	scopes := make([]compiledScope, 0, len(specs))
	for _, spec := range specs {
		var scope globScope
		err := json.Unmarshal([]byte(spec), &scope)
		if err != nil {
			return nil, errors.Fatalf("--iexclude-scoped-glob: %v", err)
		}

		for i, path := range scope.Paths {
			if !filepath.IsAbs(path) {
				return nil, errors.Fatalf("--iexclude-scoped-glob: path %q is not absolute", path)
			}

			scope.Paths[i] = filepath.Clean(path)
		}

		globs := make([]filter.Glob, 0, len(scope.Patterns))
		for _, pattern := range scope.Patterns {
			glob, err := filter.ParseGlob(pattern)
			if err != nil {
				return nil, errors.Fatalf("--iexclude-scoped-glob: Invalid exclusion pattern '%s': %v", pattern, err)
			}

			globs = append(globs, glob)
		}

		scopes = append(scopes, compiledScope{paths: scope.Paths, globs: globs})
	}

	return func(item string) bool {
		inScope := false
		for _, scope := range scopes {
			for _, root := range scope.paths {
				if !fs.HasPathPrefix(root, item) {
					continue
				}

				inScope = true
				rejected := false
				for path := item; ; path = filepath.Dir(path) {
					for _, glob := range scope.globs {
						if glob.Match(filepath.ToSlash(path)) {
							rejected = true
							break
						}
					}

					if rejected || filepath.Clean(path) == root {
						break
					}
				}

				if !rejected {
					return false
				}
			}
		}

		if !inScope {
			return false
		}

		for _, scope := range scopes {
			for _, root := range scope.paths {
				if root != filepath.Clean(item) && fs.HasPathPrefix(item, root) {
					return false
				}
			}
		}

		debug.Log("path %q excluded by a scoped glob pattern", item)
		return true
	}, nil
}
