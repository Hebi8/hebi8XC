package update

import (
	"archive/tar"
	"archive/zip"
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

const checksumsAssetName = "checksums.txt"

// ArchiveAssetName returns the expected GitHub Release archive name for a
// given tag, OS and architecture.
func ArchiveAssetName(tag, goos, goarch string) string {
	ext := ".tar.gz"
	if goos == "windows" {
		ext = ".zip"
	}
	return fmt.Sprintf("h8c_%s_%s_%s%s", tag, goos, goarch, ext)
}

// BinaryName returns the expected executable name inside the release archive.
func BinaryName(goos string) string {
	if goos == "windows" {
		return "h8c.exe"
	}
	return "h8c"
}

func findAsset(rel Release, name string) (Asset, bool) {
	for _, a := range rel.Assets {
		if a.Name == name {
			return a, true
		}
	}
	return Asset{}, false
}

// ParseChecksums parses a sha256sum-formatted checksums.txt file into a map of
// filename -> lowercase 64-character hex SHA-256 digest.
func ParseChecksums(data []byte) (map[string]string, error) {
	out := make(map[string]string)
	sc := bufio.NewScanner(bytes.NewReader(data))
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		sep := strings.IndexAny(line, " \t")
		if sep <= 0 {
			return nil, fmt.Errorf("checksums.txt line %d: malformed entry", lineNo)
		}
		sum := strings.ToLower(line[:sep])
		name := strings.TrimLeft(line[sep:], " \t")
		name = strings.TrimPrefix(name, "*")
		if name == "" {
			return nil, fmt.Errorf("checksums.txt line %d: missing filename", lineNo)
		}
		if len(sum) != 64 {
			return nil, fmt.Errorf("checksums.txt line %d: invalid SHA-256 digest length %d", lineNo, len(sum))
		}
		if _, err := hex.DecodeString(sum); err != nil {
			return nil, fmt.Errorf("checksums.txt line %d: invalid hex digest: %w", lineNo, err)
		}
		if prev, exists := out[name]; exists && prev != sum {
			return nil, fmt.Errorf("checksums.txt line %d: conflicting checksums for %q", lineNo, name)
		}
		out[name] = sum
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("reading checksums.txt: %w", err)
	}
	return out, nil
}

// VerifySHA256 compares two 64-character hex digests and returns a descriptive
// error if they differ.
func VerifySHA256(gotHex, wantHex string) error {
	got := strings.ToLower(strings.TrimSpace(gotHex))
	want := strings.ToLower(strings.TrimSpace(wantHex))
	if len(got) != 64 || len(want) != 64 || subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
		return fmt.Errorf("SHA-256 checksum mismatch: got %s, want %s", got, want)
	}
	return nil
}

// ExtractBinary extracts only the root regular file wantBinary from a .tar.gz
// or .zip archive into dst, enforcing maxBytes and rejecting irregular files
// or empty binaries.
func ExtractBinary(archivePath, assetName, wantBinary string, dst io.Writer, maxBytes int64) (int64, error) {
	switch {
	case strings.HasSuffix(assetName, ".tar.gz"):
		return extractTarGz(archivePath, assetName, wantBinary, dst, maxBytes)
	case strings.HasSuffix(assetName, ".zip"):
		return extractZip(archivePath, assetName, wantBinary, dst, maxBytes)
	default:
		return 0, fmt.Errorf("unsupported archive format %q", assetName)
	}
}

func isRootEntry(name, want string) bool {
	return name == want || name == "./"+want
}

func extractTarGz(archivePath, assetName, wantBinary string, dst io.Writer, maxBytes int64) (int64, error) {
	f, err := os.Open(archivePath)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	gz, err := gzip.NewReader(f)
	if err != nil {
		return 0, fmt.Errorf("opening gzip archive %s: %w", assetName, err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	var written int64
	found := false
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return 0, fmt.Errorf("reading tar archive %s: %w", assetName, err)
		}
		if !isRootEntry(hdr.Name, wantBinary) {
			continue
		}
		if found {
			return 0, fmt.Errorf("archive %s contains duplicate %s entries", assetName, wantBinary)
		}
		if hdr.Typeflag != tar.TypeReg && hdr.Typeflag != tar.TypeRegA {
			return 0, fmt.Errorf("archive %s entry %q is not a regular file", assetName, hdr.Name)
		}
		if hdr.Size > maxBytes {
			return 0, fmt.Errorf("archive %s entry %q exceeds size limit of %d bytes", assetName, hdr.Name, maxBytes)
		}
		n, err := io.Copy(dst, io.LimitReader(tr, maxBytes+1))
		if err != nil {
			return 0, fmt.Errorf("extracting %s from %s: %w", wantBinary, assetName, err)
		}
		if n > maxBytes {
			return 0, fmt.Errorf("archive %s entry %q exceeds size limit of %d bytes", assetName, hdr.Name, maxBytes)
		}
		if n == 0 {
			return 0, fmt.Errorf("archive %s entry %q is empty", assetName, hdr.Name)
		}
		written = n
		found = true
	}
	if err := gz.Close(); err != nil {
		return 0, fmt.Errorf("closing gzip archive %s: %w", assetName, err)
	}
	if !found {
		return 0, fmt.Errorf("archive %s does not contain %s", assetName, wantBinary)
	}
	return written, nil
}

func extractZip(archivePath, assetName, wantBinary string, dst io.Writer, maxBytes int64) (int64, error) {
	zr, err := zip.OpenReader(archivePath)
	if err != nil {
		return 0, fmt.Errorf("opening zip archive %s: %w", assetName, err)
	}
	defer zr.Close()

	var target *zip.File
	for _, zf := range zr.File {
		if !isRootEntry(zf.Name, wantBinary) {
			continue
		}
		if target != nil {
			return 0, fmt.Errorf("archive %s contains duplicate %s entries", assetName, wantBinary)
		}
		target = zf
	}
	if target == nil {
		return 0, fmt.Errorf("archive %s does not contain %s", assetName, wantBinary)
	}
	mode := target.Mode()
	if target.FileInfo().IsDir() || mode&os.ModeSymlink != 0 || !mode.IsRegular() {
		return 0, fmt.Errorf("archive %s entry %q is not a regular file", assetName, target.Name)
	}
	if target.UncompressedSize64 > uint64(maxBytes) {
		return 0, fmt.Errorf("archive %s entry %q exceeds size limit of %d bytes", assetName, target.Name, maxBytes)
	}
	rc, err := target.Open()
	if err != nil {
		return 0, fmt.Errorf("opening %s in %s: %w", wantBinary, assetName, err)
	}
	defer rc.Close()

	n, err := io.Copy(dst, io.LimitReader(rc, maxBytes+1))
	if err != nil {
		return 0, fmt.Errorf("extracting %s from %s: %w", wantBinary, assetName, err)
	}
	if n > maxBytes {
		return 0, fmt.Errorf("archive %s entry %q exceeds size limit of %d bytes", assetName, target.Name, maxBytes)
	}
	if n == 0 {
		return 0, fmt.Errorf("archive %s entry %q is empty", assetName, target.Name)
	}
	if err := rc.Close(); err != nil {
		return 0, fmt.Errorf("closing %s in %s: %w", wantBinary, assetName, err)
	}
	return n, nil
}
