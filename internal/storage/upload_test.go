package storage

import (
	"fmt"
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

func TestNewRepoWithoutRemote(t *testing.T) {
	opts := config.DefaultOptions()

	for _, kind := range []string{"none", ""} {
		repo, err := NewRepo(kind, &opts)
		if err != nil {
			t.Errorf("%q: unexpected error: %v", kind, err)
		}

		if repo != nil {
			t.Errorf("%q: got %v, want a nil repo", kind, repo)
		}
	}
}

func TestNewRepoUnknown(t *testing.T) {
	opts := config.DefaultOptions()

	repo, err := NewRepo("unknown", &opts)
	if err == nil {
		t.Error("expected an error with an unknown repo type")
	}

	if repo != nil {
		t.Errorf("got %v, want a nil repo", repo)
	}
}
