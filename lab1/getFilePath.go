package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const rootDir = "www"

var contentTypes = map[string]string{
	".txt":  "text/plain",
	".html": "text/html",
	".css":  "text/css",
	".gif":  "image/gif",
	".jpeg": "image/jpeg",
	".jpg":  "image/jpeg",
}

func getFilePath(requestPath string) (string, string, error) {

	// Handle the root URL.
	if requestPath == "/" {
		requestPath = "/index.html"
	}

	// Remove the first slash.
	relativePath := strings.TrimPrefix(requestPath, "/")

	// Validate the requested path.
	if !filepathIsLocal(relativePath) {
		return "", "", fmt.Errorf("invalid file path")
	}

	// Find the file extension.
	ext := strings.ToLower(filepath.Ext(relativePath))

	// Find the corresponding MIME type.
	mimeType, ok := contentTypes[ext]
	if !ok {
		return "", "", fmt.Errorf("unsupported file type")
	}

	// Get the absolute root directory.
	rootAbs, err := filepath.Abs(rootDir)
	if err != nil {
		return "", "", err
	}

	// Resolve symlinks in the root directory.
	resolvedRoot, err := filepath.EvalSymlinks(rootAbs)
	if err != nil {
		return "", "", err
	}

	// Build the requested file path.
	candidate := filepath.Join(
		resolvedRoot,
		filepath.FromSlash(relativePath),
	)

	// Resolve symlinks in the requested path.
	resolvedPath, err := filepath.EvalSymlinks(candidate)

	if err != nil {
		// If the file does not exist, allow POST
		// to create a new file in an existing directory.
		if !os.IsNotExist(err) {
			return "", "", fmt.Errorf("invalid file path")
		}

		parent, parentErr := filepath.EvalSymlinks(
			filepath.Dir(candidate),
		)

		if parentErr != nil {
			return "", "", fmt.Errorf("invalid file path")
		}

		resolvedPath = filepath.Join(
			parent,
			filepath.Base(candidate),
		)
	}

	// Verify that the resolved path stays inside www.
	rel, err := filepath.Rel(resolvedRoot, resolvedPath)

	if err != nil ||
		rel == ".." ||
		strings.HasPrefix(rel, ".."+string(filepath.Separator)) ||
		filepath.IsAbs(rel) {
		return "", "", fmt.Errorf("access outside www is not allowed")
	}

	return resolvedPath, mimeType, nil
}

// filepathIsLocal checks that the path is safe and relative.
func filepathIsLocal(p string) bool {
	return p != "" &&
		p != "." &&
		filepath.IsLocal(p) &&
		!strings.Contains(p, "\\")
}
