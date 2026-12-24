package storage

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/orgrim/pg_back/internal/config"
	"github.com/orgrim/pg_back/internal/helpers"
	"github.com/orgrim/pg_back/internal/logger"
)

func TestExpandHomeDir(t *testing.T) {
	u, err := user.Current()
	if err != nil {
		t.Errorf("could not get current user: %s", err)
	}

	var tests = []struct {
		input string
		want  string
	}{
		{"", "."},
		{"/truc/truc/../muche", "/truc/muche"},
		{"./truc/muche", "truc/muche"},
		{"~/truc/muche/dir", filepath.Clean(filepath.Join(u.HomeDir, "/truc/muche/dir"))},
		{
			fmt.Sprintf("~%s/truc/muche", u.Username),
			filepath.Clean(filepath.Join(u.HomeDir, "/truc/muche")),
		},
	}

	if runtime.GOOS == "windows" {
		tests = []struct {
			input string
			want  string
		}{
			{"", "."},
			{"/truc/truc/../muche", "\\truc\\muche"},
			{"./truc/muche", "truc\\muche"},
			{"~/truc/muche/dir", filepath.Clean(filepath.Join(u.HomeDir, "/truc/muche/dir"))},
			{
				fmt.Sprintf("~%s/truc/muche", u.Username),
				filepath.Clean(filepath.Join(u.HomeDir, "/truc/muche")),
			},
		}
	}

	for i, st := range tests {
		t.Run(fmt.Sprintf("%v", i), func(t *testing.T) {
			got, err := expandHomeDir(st.input)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}

			if got != st.want {
				t.Errorf("got: %v, want %v", got, st.want)
			}
		})
	}
}

func TestRelPath(t *testing.T) {
	var tests = []struct {
		basedir string
		path    string
		want    string
	}{
		{"/var/truc/dir", "/var/truc/dir/dump.d/file", "dump.d/file"},
		{"/var/{dbname}/dir", "/var/b1/dir/b1.dump", "b1/dir/b1.dump"},
	}

	if runtime.GOOS == "windows" {
		tests = []struct {
			basedir string
			path    string
			want    string
		}{
			{"C:\\var\\truc\\dir", "C:\\var\\truc\\dir\\dump.d\\file", "dump.d\\file"},
			{"C:\\var\\{dbname}\\dir", "C:\\var\\b1\\dir\\b1.dump", "b1\\dir\\b1.dump"},
		}
	}

	for i, st := range tests {
		t.Run(fmt.Sprintf("%v", i), func(t *testing.T) {
			got := helpers.RelPath(logger.NewLevelLog(), st.basedir, st.path)
			if got != st.want {
				t.Errorf("got: %v, want %v", got, st.want)
			}
		})
	}
}

func TestForwardSlashes(t *testing.T) {
	var tests = []struct {
		path string
		want string
	}{
		{"/var/truc/dir", "/var/truc/dir"},
	}

	if runtime.GOOS == "windows" {
		tests = []struct {
			path string
			want string
		}{
			{"b1\\dir\\b1.dump", "b1/dir/b1.dump"},
		}
	}

	for i, st := range tests {
		t.Run(fmt.Sprintf("%v", i), func(t *testing.T) {
			got := forwardSlashes(st.path)
			if got != st.want {
				t.Errorf("got: %v, want %v", got, st.want)
			}
		})
	}
}

func TestS3EndpointURL(t *testing.T) {
	var tests = []struct {
		endpoint   string
		disableTLS bool
		want       string
	}{
		{"garage.local:9000", false, "https://garage.local:9000"},
		{"garage.local:9000", true, "http://garage.local:9000"},
		{"https://garage.local:9000", true, "https://garage.local:9000"},
		{"http://garage.local:9000", false, "http://garage.local:9000"},
	}

	for i, st := range tests {
		t.Run(fmt.Sprintf("%v", i), func(t *testing.T) {
			if got := s3EndpointURL(st.endpoint, st.disableTLS); got != st.want {
				t.Errorf("got %q, want %q", got, st.want)
			}
		})
	}
}

func TestAzRepoUploadTarget(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.URL.Path
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	t.Setenv("AZURE_STORAGE_ACCOUNT", "")
	repo, err := NewAzRepo(config.Options{AzureContainer: "backups", AzureEndpoint: srv.URL})
	if err != nil {
		t.Fatalf("could not create repo: %v", err)
	}

	path := filepath.Join(t.TempDir(), "b1.dump")
	if err := os.WriteFile(path, []byte("dump"), 0o600); err != nil {
		t.Fatalf("could not create file: %v", err)
	}

	if err := repo.Upload(logger.NewLevelLog(), path, filepath.Join("prefix", "b1.dump")); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := "/backups/prefix/b1.dump"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
