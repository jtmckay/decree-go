package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/jtmckay/decree-go/internal/config"
	"github.com/jtmckay/decree-go/internal/decreetest"
)

// composeConfig is the config example/compose.yml runs decree-go on, as
// the container sees it.
const composeConfig = "/project/.decree/decree-go.compose.yml"

// composeService is the part of a compose service the tests read.
type composeService struct {
	Image      string   `yaml:"image" json:"image"`
	User       string   `yaml:"user" json:"user"`
	Entrypoint []string `yaml:"entrypoint" json:"entrypoint"`
	Volumes    []string `yaml:"volumes"`
	DependsOn  map[string]struct {
		Condition string `yaml:"condition" json:"condition"`
	} `yaml:"depends_on" json:"depends_on"`
}

// TestComposeExample: example/compose.yml runs three containers, nats,
// decree and decree-go; decree runs `decree install && decree daemon`, and
// shares .decree/ with decree-go (read-only there) under one user; decree-go
// runs on decree-go.compose.yml once nats is healthy.
func TestComposeExample(t *testing.T) {
	raw, err := os.ReadFile("../../example/compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Services map[string]composeService `yaml:"services"`
	}
	if err := yaml.Unmarshal(raw, &file); err != nil {
		t.Fatalf("example/compose.yml: %v", err)
	}
	var names []string
	for name := range file.Services {
		names = append(names, name)
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"decree", "decree-go", "nats"}) {
		t.Fatalf("services %v, want decree, decree-go and nats", names)
	}
	decree, gw := file.Services["decree"], file.Services["decree-go"]
	if decree.User == "" || decree.User != gw.User {
		t.Errorf("users %q and %q, want one uid/gid for decree and decree-go", decree.User, gw.User)
	}
	if !slices.Contains(decree.Volumes, "./.decree:/project/.decree") || !slices.Contains(decree.Volumes, ".:/project") {
		t.Errorf("decree's volumes %q, want the project and its .decree/ read-write", decree.Volumes)
	}
	if !slices.Equal(gw.Volumes, []string{"./.decree:/project/.decree:ro"}) {
		t.Errorf("decree-go's volumes %q, want only .decree/, read-only", gw.Volumes)
	}
	if cmd := strings.Join(decree.Entrypoint, " "); !strings.Contains(cmd, "decree install && exec decree daemon") {
		t.Errorf("decree runs %q, want decree install && decree daemon", cmd)
	}
	if !slices.Equal(gw.Entrypoint, []string{"decree-go", "-config", composeConfig}) {
		t.Errorf("decree-go runs %q, want decree-go -config %s", gw.Entrypoint, composeConfig)
	}
	if gw.DependsOn["nats"].Condition != "service_healthy" {
		t.Errorf("decree-go depends on %+v, want nats healthy: egress checks its stream at start", gw.DependsOn)
	}
	if !strings.HasPrefix(gw.Image, "ghcr.io/jtmckay/decree-go") {
		t.Errorf("decree-go's image %q", gw.Image)
	}
}

// TestComposeExampleDockerConfig: `docker compose config` finds
// example/compose.yml valid, with decree and decree-go sharing the
// .decree bind mount and one user. Skipped without docker compose; it
// reads only the files, never the network.
func TestComposeExampleDockerConfig(t *testing.T) {
	docker, err := exec.LookPath("docker")
	if err == nil {
		err = exec.Command(docker, "compose", "version").Run()
	}
	if err != nil {
		t.Skip("docker compose is not available")
	}
	cmd := exec.Command(docker, "compose", "-f", "../../example/compose.yml", "config", "--format", "json")
	cmd.Env = append(os.Environ(), "DECREE_GO_SECRET="+strings.Repeat("a", 64), "DECREE_GO_MCP_SECRET="+strings.Repeat("b", 64))
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("docker compose config: %v\n%s", err, stderr.String())
	}
	var cfg struct {
		Services map[string]struct {
			User    string `json:"user"`
			Volumes []struct {
				Type, Source, Target string
				ReadOnly             bool `json:"read_only"`
			} `json:"volumes"`
		} `json:"services"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &cfg); err != nil {
		t.Fatalf("docker compose config: %v\n%s", err, stdout.String())
	}
	example, err := filepath.Abs("../../example/.decree")
	if err != nil {
		t.Fatal(err)
	}
	shares := func(name string) (bool, bool) {
		for _, v := range cfg.Services[name].Volumes {
			if v.Type == "bind" && v.Source == example && v.Target == "/project/.decree" {
				return true, v.ReadOnly
			}
		}
		return false, false
	}
	if ok, ro := shares("decree"); !ok || ro {
		t.Errorf("decree's volumes %+v, want %s at /project/.decree, read-write", cfg.Services["decree"].Volumes, example)
	}
	if ok, ro := shares("decree-go"); !ok || !ro {
		t.Errorf("decree-go's volumes %+v, want %s at /project/.decree, read-only", cfg.Services["decree-go"].Volumes, example)
	}
	if u := cfg.Services["decree"].User; u == "" || u != cfg.Services["decree-go"].User {
		t.Errorf("users %q and %q, want one", u, cfg.Services["decree-go"].User)
	}
	t.Logf("docker compose config: valid; decree and decree-go share %s as user %s", example, cfg.Services["decree"].User)
}

// TestComposeExampleConfig: decree-go.compose.yml matches the schema, and
// passes -check in a project with the example's machines: HTTP, a NATS
// emit, reply and status endpoint, egress and MCP.
func TestComposeExampleConfig(t *testing.T) {
	raw, err := os.ReadFile("../../example/.decree/decree-go.compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(raw), schemaLine) {
		t.Errorf("decree-go.compose.yml does not start with %q", schemaLine)
	}
	if err := compileSchema(t).Validate(yamlInstance(t, string(raw))); err != nil {
		t.Errorf("decree-go.compose.yml does not match the schema:\n%v", err)
	}

	proj := t.TempDir()
	for _, m := range []string{"notify", "review"} {
		b, err := os.ReadFile(filepath.Join("../../example/.decree/machines", m, "machine.yml"))
		if err != nil {
			t.Fatal(err)
		}
		write(t, config.MachineFile(proj, m), string(b))
	}
	path := filepath.Join(proj, ".decree", "decree-go.compose.yml")
	write(t, path, string(raw))
	stub := decreetest.New(t)
	stub.OnPath(t)
	t.Setenv(config.ListenEnv, "")
	t.Setenv(config.DaemonEnv, "")
	t.Setenv(config.OpenAPIEnv, "")
	t.Setenv("DECREE_GO_SECRET", strings.Repeat("a", 64))
	t.Setenv(config.DefaultMCPSecretEnv, strings.Repeat("m", 64))
	code, out, errOut := runCLI("-check", "-config", path)
	if code != 0 || out != "config ok: 5 endpoints\n" {
		t.Fatalf("exit %d, stdout %q, stderr %q; want 0 and 5 endpoints", code, out, errOut)
	}

	c, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	actions := map[string]bool{}
	for _, ep := range c.Endpoints {
		src := "http"
		if ep.NATS != nil {
			src = "nats"
		}
		actions[src+":"+ep.Action] = true
	}
	for _, want := range []string{"http:emit", "nats:emit", "nats:reply", "nats:status"} {
		if !actions[want] {
			t.Errorf("no %s endpoint: %v", want, actions)
		}
	}
	if c.NATS == nil || c.NATS.Egress == nil || c.MCP == nil {
		t.Errorf("want egress and MCP configured")
	}
}
