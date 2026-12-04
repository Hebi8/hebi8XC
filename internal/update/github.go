package update

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultRepo is the public GitHub repository hosting h8c releases.
	DefaultRepo = "Hebi8/hebi8XC"
	// DefaultAPIBase is the GitHub REST API origin.
	DefaultAPIBase = "https://api.github.com"

	githubAPIVersion         = "2022-11-28"
	defaultMaxMetadataBytes  = 1 << 20   // 1 MiB
	defaultMaxChecksumsBytes = 64 << 10  // 64 KiB
	defaultMaxArchiveBytes   = 128 << 20 // 128 MiB
	defaultMaxBinaryBytes    = 256 << 20 // 256 MiB
	maxRedirects             = 10
)

// Release is the subset of a GitHub Release payload used by h8c update.
type Release struct {
	TagName    string  `json:"tag_name"`
	Draft      bool    `json:"draft"`
	Prerelease bool    `json:"prerelease"`
	Assets     []Asset `json:"assets"`
}

// Asset is a single downloadable file attached to a GitHub Release.
type Asset struct {
	Name               string `json:"name"`
	BrowserDownloadURL string `json:"browser_download_url"`
	Size               int64  `json:"size"`
}

// StatusError is a non-2xx HTTP answer from GitHub.
type StatusError struct {
	Status  int
	Message string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("GitHub answered %d: %s", e.Status, e.Message)
}

func (u *Updater) repo() string {
	if u.Repo != "" {
		return u.Repo
	}
	return DefaultRepo
}

func (u *Updater) apiBase() string {
	if u.APIBase != "" {
		return strings.TrimRight(u.APIBase, "/")
	}
	return DefaultAPIBase
}

func (u *Updater) maxChecksumsBytes() int64 {
	if u.MaxChecksumsBytes > 0 {
		return u.MaxChecksumsBytes
	}
	return defaultMaxChecksumsBytes
}

func (u *Updater) maxArchiveBytes() int64 {
	if u.MaxArchiveBytes > 0 {
		return u.MaxArchiveBytes
	}
	return defaultMaxArchiveBytes
}

func (u *Updater) maxBinaryBytes() int64 {
	if u.MaxBinaryBytes > 0 {
		return u.MaxBinaryBytes
	}
	return defaultMaxBinaryBytes
}

func (u *Updater) apiHTTPClient() *http.Client {
	base := u.HTTPClient
	if base == nil {
		base = &http.Client{Timeout: 15 * time.Second}
	}
	return u.clientWithSafeRedirects(base)
}

func (u *Updater) downloadHTTPClient() *http.Client {
	base := u.DownloadClient
	if base == nil {
		if u.HTTPClient != nil {
			base = u.HTTPClient
		} else {
			tr := http.DefaultTransport.(*http.Transport).Clone()
			tr.ResponseHeaderTimeout = 30 * time.Second
			base = &http.Client{
				Transport: tr,
				Timeout:   5 * time.Minute,
			}
		}
	}
	return u.clientWithSafeRedirects(base)
}

func (u *Updater) clientWithSafeRedirects(base *http.Client) *http.Client {
	hc := *base
	prev := base.CheckRedirect
	hc.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= maxRedirects {
			return fmt.Errorf("stopped after %d redirects", maxRedirects)
		}
		if _, err := validateURL(req.URL.String(), u.AllowLoopbackHTTP); err != nil {
			return err
		}
		// Never forward Authorization even if a caller somehow injected one.
		req.Header.Del("Authorization")
		if prev != nil {
			return prev(req, via)
		}
		return nil
	}
	return &hc
}

func validateURL(rawURL string, allowLoopbackHTTP bool) (*url.URL, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid URL %q: %w", rawURL, err)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("invalid URL %q: missing host", rawURL)
	}
	switch parsed.Scheme {
	case "https":
		return parsed, nil
	case "http":
		if allowLoopbackHTTP && isLoopbackHost(parsed.Hostname()) {
			return parsed, nil
		}
		return nil, fmt.Errorf("refusing non-HTTPS URL %q", rawURL)
	default:
		return nil, fmt.Errorf("refusing unsupported URL scheme %q in %q", parsed.Scheme, rawURL)
	}
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (u *Updater) fetchRelease(ctx context.Context, explicitTag string) (Release, SemVer, error) {
	path := "/repos/" + u.repo() + "/releases/latest"
	if explicitTag != "" {
		path = "/repos/" + u.repo() + "/releases/tags/" + url.PathEscape(explicitTag)
	}
	reqURL := u.apiBase() + path
	if _, err := validateURL(reqURL, u.AllowLoopbackHTTP); err != nil {
		return Release{}, SemVer{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return Release{}, SemVer{}, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", githubAPIVersion)
	req.Header.Set("User-Agent", "h8c-updater")

	resp, err := u.apiHTTPClient().Do(req)
	if err != nil {
		return Release{}, SemVer{}, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, defaultMaxMetadataBytes+1))
	if err != nil {
		return Release{}, SemVer{}, err
	}
	if len(raw) > defaultMaxMetadataBytes {
		return Release{}, SemVer{}, fmt.Errorf("GitHub release metadata exceeded %d bytes", defaultMaxMetadataBytes)
	}
	if resp.StatusCode/100 != 2 {
		se := statusError(resp, raw)
		if resp.StatusCode == http.StatusNotFound {
			if explicitTag != "" {
				return Release{}, SemVer{}, fmt.Errorf("release %s not found: %w", explicitTag, se)
			}
			return Release{}, SemVer{}, fmt.Errorf("no published release found for %s: %w", u.repo(), se)
		}
		return Release{}, SemVer{}, se
	}

	var rel Release
	if err := json.Unmarshal(raw, &rel); err != nil {
		return Release{}, SemVer{}, fmt.Errorf("decoding GitHub release metadata: %w", err)
	}
	if rel.Draft {
		return Release{}, SemVer{}, fmt.Errorf("release %s is a draft and cannot be installed", rel.TagName)
	}
	sv, err := ParseSemVer(rel.TagName)
	if err != nil {
		return Release{}, SemVer{}, fmt.Errorf("release has invalid tag %q: %w", rel.TagName, err)
	}
	if explicitTag == "" && (rel.Prerelease || len(sv.Prerelease) > 0) {
		return Release{}, SemVer{}, fmt.Errorf("latest release %s is a prerelease; pass --version %s to install it", rel.TagName, rel.TagName)
	}
	if explicitTag != "" && rel.TagName != explicitTag {
		return Release{}, SemVer{}, fmt.Errorf("requested release %s, but GitHub returned %s", explicitTag, rel.TagName)
	}
	return rel, sv, nil
}

func (u *Updater) downloadBytes(ctx context.Context, rawURL string, maxBytes int64) ([]byte, error) {
	if _, err := validateURL(rawURL, u.AllowLoopbackHTTP); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "h8c-updater")

	resp, err := u.downloadHTTPClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, statusError(resp, snippet)
	}
	if resp.ContentLength > maxBytes {
		return nil, fmt.Errorf("download exceeded size limit of %d bytes", maxBytes)
	}

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("reading download: %w", err)
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("download exceeded size limit of %d bytes", maxBytes)
	}
	if resp.ContentLength >= 0 && int64(len(data)) != resp.ContentLength {
		return nil, fmt.Errorf("download truncated: got %d of %d bytes", len(data), resp.ContentLength)
	}
	return data, nil
}

func (u *Updater) downloadToTempAndHash(ctx context.Context, rawURL, dir string, maxBytes int64) (string, int64, string, error) {
	if _, err := validateURL(rawURL, u.AllowLoopbackHTTP); err != nil {
		return "", 0, "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return "", 0, "", err
	}
	req.Header.Set("User-Agent", "h8c-updater")

	resp, err := u.downloadHTTPClient().Do(req)
	if err != nil {
		return "", 0, "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", 0, "", statusError(resp, snippet)
	}
	if resp.ContentLength > maxBytes {
		return "", 0, "", fmt.Errorf("archive download exceeded size limit of %d bytes", maxBytes)
	}

	tmp, err := os.CreateTemp(dir, ".h8c-archive-*")
	if err != nil {
		return "", 0, "", err
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		tmp.Close()
		os.Remove(tmpPath)
	}

	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		cleanup()
		return "", 0, "", fmt.Errorf("downloading archive: %w", err)
	}
	if n > maxBytes {
		cleanup()
		return "", 0, "", fmt.Errorf("archive download exceeded size limit of %d bytes", maxBytes)
	}
	if resp.ContentLength >= 0 && n != resp.ContentLength {
		cleanup()
		return "", 0, "", fmt.Errorf("archive download truncated: got %d of %d bytes", n, resp.ContentLength)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath)
		return "", 0, "", err
	}
	return tmpPath, n, hex.EncodeToString(h.Sum(nil)), nil
}

func statusError(resp *http.Response, body []byte) error {
	var msg struct {
		Message string `json:"message"`
	}
	_ = json.Unmarshal(body, &msg)
	e := &StatusError{Status: resp.StatusCode, Message: msg.Message}
	if e.Message == "" {
		e.Message = http.StatusText(resp.StatusCode)
	}
	if resp.Header.Get("X-RateLimit-Remaining") == "0" {
		e.Message = "rate limit reached"
		if reset, err := strconv.ParseInt(resp.Header.Get("X-RateLimit-Reset"), 10, 64); err == nil {
			e.Message += ", resets at " + time.Unix(reset, 0).Format(time.TimeOnly)
		}
	}
	return e
}

// IsNotFound reports whether err is a GitHub 404 answer.
func IsNotFound(err error) bool {
	var se *StatusError
	return errors.As(err, &se) && se.Status == http.StatusNotFound
}
