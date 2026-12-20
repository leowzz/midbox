package home

import (
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
)

var (
	identity      = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,47}$`)
	metricName    = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_.-]{0,62}$`)
	metricUnit    = regexp.MustCompile(`^[a-zA-Z0-9%][a-zA-Z0-9%./_-]{0,14}$`)
	errConfig     = errors.New("expected a bounded, valid home configuration")
	errCredential = errors.New("expected a private file with a 256-bit lowercase hex token")
)

func regularFile(path string, max int64, private bool) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > max || info.Size() == 0 {
		return nil, errConfig
	}
	if private && runtime.GOOS != "windows" && info.Mode().Perm() != 0600 && info.Mode().Perm() != 0400 {
		return nil, errCredential
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, errConfig
	}
	defer f.Close()
	actual, err := f.Stat()
	if err != nil || !os.SameFile(info, actual) || info.Mode() != actual.Mode() {
		return nil, errConfig
	}
	buf, err := io.ReadAll(io.LimitReader(f, max+1))
	if err != nil || int64(len(buf)) > max {
		return nil, errConfig
	}
	return buf, nil
}

func loadDocument(path string, dst any, paths ...*string) error {
	path, err := filepath.Abs(path)
	if err != nil {
		return errConfig
	}
	b, err := regularFile(path, 16<<10, false)
	if err != nil || json.Unmarshal(b, dst, json.RejectUnknownMembers(true)) != nil {
		return errConfig
	}
	for _, v := range paths {
		if strings.TrimSpace(*v) == "" || strings.ContainsAny(*v, "\r\n\x00") {
			return errConfig
		}
		if !filepath.IsAbs(*v) {
			*v = filepath.Join(filepath.Dir(path), *v)
		}
		*v = filepath.Clean(*v)
	}
	return nil
}

func LoadConfig(path string) (Config, error) {
	var c Config
	if err := loadDocument(path, &c, &c.WriteTokenFile, &c.ReadTokenFile, &c.StateDir); err != nil {
		return Config{}, err
	}
	if _, err := PlanFor(c); err != nil {
		return Config{}, err
	}
	return c, nil
}

func LoadObserver(path string) (ObserverConfig, error) {
	var c ObserverConfig
	if err := loadDocument(path, &c, &c.ReadTokenFile); err != nil || !validObserver(c) {
		return ObserverConfig{}, errConfig
	}
	return c, nil
}

func localAddress(addr string) bool {
	ap, err := netip.ParseAddrPort(addr)
	return err == nil && ap.Addr().String() == "127.0.0.1" && ap.Port() >= 1024 && ap.String() == addr
}

func validObserver(c ObserverConfig) bool {
	return c.Version == 1 && identity.MatchString(c.Target) && localAddress(c.ReadAddr) && filepath.IsAbs(c.ReadTokenFile)
}

func validLimits(retention, body, batch, rate, concurrency, interval int) bool {
	return retention >= 1 && retention <= 240 && body >= 1024 && body <= 262144 && batch >= 1 && batch <= 1024 &&
		rate >= 1 && rate <= 100 && concurrency >= 1 && concurrency <= 16 && interval >= 1 && interval <= 60
}

// PlanFor is side-effect free. Serve separately verifies credentials and obtains
// the state directory lock before either listener accepts requests.
func PlanFor(c Config) (Plan, error) {
	if !validObserver(ObserverConfig{c.Version, c.Target, c.ReadAddr, c.ReadTokenFile}) ||
		!identity.MatchString(c.Source) || !identity.MatchString(c.Owner) {
		return Plan{}, errors.New("invalid version, identity or read endpoint")
	}
	if !localAddress(c.IngestAddr) || c.IngestAddr == c.ReadAddr {
		return Plan{}, errors.New("use two distinct 127.0.0.1 ports above 1023")
	}
	if !filepath.IsAbs(c.StateDir) || !filepath.IsAbs(c.WriteTokenFile) || filepath.Clean(c.WriteTokenFile) == filepath.Clean(c.ReadTokenFile) {
		return Plan{}, errors.New("separate the state directory and credential files")
	}
	for _, path := range []string{c.WriteTokenFile, c.ReadTokenFile} {
		if rel, err := filepath.Rel(c.StateDir, path); err == nil && filepath.IsLocal(rel) {
			return Plan{}, errors.New("store credentials outside the state directory")
		}
	}
	if !validLimits(c.RetentionMinutes, c.MaxBodyBytes, c.MaxBatchPoints, c.RequestsPerSecond, c.MaxInflight, c.CheckpointSeconds) {
		return Plan{}, errors.New("all receiver limits must be set and within bounds")
	}
	if len(c.Metrics) < 1 || len(c.Metrics) > 12 {
		return Plan{}, errors.New("allow 1 to 12 distinct gauges")
	}
	names := make(map[string]bool)
	for _, m := range c.Metrics {
		if !metricName.MatchString(m.Name) || !metricUnit.MatchString(m.Unit) || names[m.Name] {
			return Plan{}, errors.New("invalid or duplicate gauge definition")
		}
		names[m.Name] = true
	}
	return Plan{
		Version: 1, Target: c.Target, Owner: c.Owner, Source: c.Source, Metrics: c.Metrics,
		IngestAddr: c.IngestAddr, ReadAddr: c.ReadAddr, RetentionMinutes: c.RetentionMinutes,
		MaxBodyBytes: c.MaxBodyBytes, MaxBatchPoints: c.MaxBatchPoints, RequestsPerSecond: c.RequestsPerSecond,
		MaxInflight: c.MaxInflight, CheckpointSeconds: c.CheckpointSeconds,
		MaxStateBytes: 2 * maxCheckpointBytes, MaxBuckets: len(c.Metrics) * c.RetentionMinutes,
		DataLoss:       "Disposable aggregates. Success means accepted in memory. All samples may be lost.",
		Recovery:       "Restart with the same identity and latest valid checkpoint. Rebuild missing samples from the source.",
		ExternalChecks: []string{"private_credentials", "exclusive_storage", "resource_limits", "restart_supervisor", "independent_alerts", "recovery_drill"},
	}, nil
}

func token(path string) (string, error) {
	b, err := regularFile(path, 65, true)
	if err != nil {
		return "", errCredential
	}
	t := strings.TrimSuffix(string(b), "\n")
	if len(t) != 64 || strings.ToLower(t) != t {
		return "", errCredential
	}
	if _, err := hex.DecodeString(t); err != nil {
		return "", errCredential
	}
	return t, nil
}
