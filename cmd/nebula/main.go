// Command nebula is the official CLI client for the NEBULA AI inference cloud.
// It is a thin, scriptable wrapper over the Control Plane API (docs/api.md §5).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/adityasatwar321/nebula/cmd/nebula/internal/client"
	cliconfig "github.com/adityasatwar321/nebula/cmd/nebula/internal/config"
	"github.com/adityasatwar321/nebula/cmd/nebula/internal/output"
	"github.com/adityasatwar321/nebula/packages/version"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

type globalOpts struct {
	apiURL string
	apiKey string
	org    string
	output output.Format
	stdout io.Writer
	stderr io.Writer
	client *client.Client
	cfg    cliconfig.Effective
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return client.ExitUser
	}

	g := &globalOpts{stdout: stdout, stderr: stderr, output: output.FormatTable}
	var flagURL, flagKey, flagOrg, flagOut string
	fs := flag.NewFlagSet("nebula", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&flagURL, "api-url", "", "NEBULA API base URL (env: NEBULA_API_URL)")
	fs.StringVar(&flagKey, "api-key", "", "NEBULA API key (env: NEBULA_API_KEY)")
	fs.StringVar(&flagOrg, "org", "", "Organization slug override (env: NEBULA_ORG)")
	fs.StringVar(&flagOut, "output", "table", "Output format: table|json|yaml")
	fs.StringVar(&flagOut, "o", "table", "Output format (shorthand)")

	// Allow global flags before the subcommand.
	if err := fs.Parse(args); err != nil {
		return client.ExitUser
	}
	rest := fs.Args()
	if len(rest) == 0 {
		printUsage(stderr)
		return client.ExitUser
	}

	f, err := output.ParseFormat(flagOut)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "error: %v\n", err)
		return client.ExitUser
	}
	g.output = f

	cfg, err := cliconfig.Load(flagURL, flagKey, flagOrg)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "error: %v\n", err)
		return client.ExitUser
	}
	g.cfg = cfg
	g.apiURL = cfg.APIURL
	g.apiKey = cfg.APIKey
	g.org = cfg.Org
	g.client = client.New(cfg.APIURL, cfg.APIKey, cfg.Org, stderr)

	cmd := rest[0]
	cmdArgs := rest[1:]

	switch cmd {
	case "help", "-h", "--help":
		printUsage(stdout)
		return client.ExitOK
	case "version":
		err = cmdVersion(ctx, g, cmdArgs)
	case "login":
		err = cmdLogin(ctx, g, cmdArgs)
	case "logout":
		err = cmdLogout(g)
	case "whoami":
		err = cmdWhoAmI(ctx, g)
	case "models":
		err = cmdModelsList(ctx, g, cmdArgs)
	case "model":
		err = cmdModel(ctx, g, cmdArgs)
	case "deploy":
		err = cmdDeploy(ctx, g, cmdArgs)
	case "deployment", "deployments":
		err = cmdDeployment(ctx, g, cmdArgs)
	case "logs":
		err = cmdLogs(ctx, g, cmdArgs)
	case "metrics":
		err = cmdMetrics(ctx, g, cmdArgs)
	case "scale":
		err = cmdScale(ctx, g, cmdArgs)
	case "rollback":
		err = cmdRollback(ctx, g, cmdArgs)
	case "rollout", "rollouts":
		err = cmdRollout(ctx, g, cmdArgs)
	case "route", "routes":
		err = cmdRoute(ctx, g, cmdArgs)
	case "experiment", "experiments":
		err = cmdExperiment(ctx, g, cmdArgs)
	case "usage":
		err = cmdUsage(ctx, g, cmdArgs)
	case "costs":
		err = cmdCosts(ctx, g, cmdArgs)
	case "audit":
		err = cmdAudit(ctx, g, cmdArgs)
	case "nodes":
		err = cmdNodes(ctx, g)
	case "keys":
		err = cmdKeys(ctx, g, cmdArgs)
	case "completion":
		err = cmdCompletion(g, cmdArgs)
	default:
		_, _ = fmt.Fprintf(stderr, "error: unknown command %q\n\n", cmd)
		printUsage(stderr)
		return client.ExitUser
	}

	if err != nil {
		_, _ = fmt.Fprintf(stderr, "error: %v\n", err)
		return client.ExitCode(err)
	}
	return client.ExitOK
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `NEBULA CLI — manage your self-hostable AI inference cloud

Usage:
  nebula [global flags] <command> [arguments]

Global flags:
  --api-url string    API base URL (env: NEBULA_API_URL)
  --api-key string    API key (env: NEBULA_API_KEY)
  --org string        Organization slug override (env: NEBULA_ORG)
  -o, --output string Output format: table|json|yaml (default "table")

Commands:
  login               Authenticate and store API key in ~/.nebula/config.yaml
  logout              Remove stored credentials
  whoami              Show the current authenticated identity and scopes
  models              List registered models
  model               Manage models (register, versions, delete)
  deploy              Deploy a model version (e.g. qwen2.5:0.5b-q4)
  deployment          Manage deployments (list, get, status, stop, start, delete)
  logs                Fetch or stream deployment worker logs
  metrics             Show deployment metrics with sparklines
  scale               Scale a deployment's replica count
  rollback            Rollback a deployment to a previous revision
  rollout             Manage canary rollouts (list, start, status, pause, resume, promote, abort)
  route               Manage traffic routes (list, get, delete)
  experiment          Manage A/B experiments (list, results, stop)
  usage               Query token and request usage
  costs               Query estimated cost report and assumptions
  audit               Query audit logs
  nodes               List cluster node inventory
  keys                Manage API keys (list, create, revoke)
  completion          Generate shell completion scripts (bash|zsh|fish|powershell)
  version             Show build info and check server contract skew
`)
}

func newFlagSet(g *globalOpts, name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(g.stderr)
	return fs
}

func cmdVersion(ctx context.Context, g *globalOpts, args []string) error {
	fs := newFlagSet(g, "version")
	if err := fs.Parse(args); err != nil {
		return &client.UserError{Message: err.Error()}
	}
	info := version.Get("nebula")
	res := map[string]any{
		"client": info,
	}
	if g.apiKey != "" {
		hdr, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/me", nil, nil, nil)
		if err == nil {
			peer := hdr.Get("X-Nebula-Contract")
			if peer != "" {
				res["server_contract"] = peer
				if msg, skew := version.ContractSkew(peer); skew {
					res["contract_warning"] = msg
				}
			}
		}
	}
	return output.Print(g.stdout, g.output, res, func(w io.Writer) error {
		_, _ = fmt.Fprintf(w, "nebula %s (commit %s, contract %s, %s)\n",
			info.Version, shortCommit(info.Commit), info.Contract, info.GoVersion)
		if sc, ok := res["server_contract"].(string); ok {
			_, _ = fmt.Fprintf(w, "server contract: %s\n", sc)
		}
		if warn, ok := res["contract_warning"].(string); ok {
			_, _ = fmt.Fprintf(w, "warning: %s\n", warn)
		}
		return nil
	})
}

func shortCommit(c string) string {
	if len(c) > 7 {
		return c[:7]
	}
	return c
}

func cmdLogin(ctx context.Context, g *globalOpts, args []string) error {
	fs := newFlagSet(g, "login")
	apiURL := fs.String("api-url", g.apiURL, "NEBULA API base URL")
	apiKey := fs.String("api-key", g.apiKey, "NEBULA API key (nbk_...)")
	org := fs.String("org", g.org, "Default organization slug")
	if err := fs.Parse(args); err != nil {
		return &client.UserError{Message: err.Error()}
	}
	if strings.TrimSpace(*apiKey) == "" {
		return &client.UserError{Message: "--api-key is required (or set NEBULA_API_KEY)"}
	}

	c := client.New(*apiURL, *apiKey, *org, g.stderr)
	var me map[string]any
	if _, _, err := c.DoJSON(ctx, http.MethodGet, "/v1/me", nil, nil, &me); err != nil {
		return err
	}
	if err := cliconfig.Save(g.cfg.Path, cliconfig.File{
		APIURL: *apiURL,
		APIKey: *apiKey,
		Org:    *org,
	}); err != nil {
		return err
	}
	return output.Print(g.stdout, g.output, map[string]any{
		"status":      "authenticated",
		"config_path": g.cfg.Path,
		"org":         str(me, "org_slug"),
		"role":        str(me, "role"),
	}, func(w io.Writer) error {
		_, _ = fmt.Fprintf(w, "Logged in to %s as %s (%s). Saved to %s (mode 0600).\n",
			*apiURL, str(me, "org_slug"), str(me, "role"), g.cfg.Path)
		return nil
	})
}

func cmdLogout(g *globalOpts) error {
	if err := cliconfig.Remove(g.cfg.Path); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(g.stdout, "Removed credentials from %s\n", g.cfg.Path)
	return nil
}

func cmdWhoAmI(ctx context.Context, g *globalOpts) error {
	var me map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/me", nil, nil, &me); err != nil {
		return err
	}
	return output.Print(g.stdout, g.output, me, func(w io.Writer) error {
		return output.Table(w, []string{"FIELD", "VALUE"}, [][]string{
			{"org_id", str(me, "org_id")},
			{"org_slug", str(me, "org_slug")},
			{"actor_type", str(me, "actor_type")},
			{"actor_label", str(me, "actor_label")},
			{"role", str(me, "role")},
			{"priority", str(me, "priority")},
			{"scopes", joinSlice(me["scopes"])},
		})
	})
}

func cmdModelsList(ctx context.Context, g *globalOpts, args []string) error {
	fs := newFlagSet(g, "models")
	limit := fs.Int("limit", 50, "Maximum number of models")
	if err := fs.Parse(args); err != nil {
		return &client.UserError{Message: err.Error()}
	}
	q := url.Values{"limit": {strconv.Itoa(*limit)}}
	var resp map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/models/registry", q, nil, &resp); err != nil {
		return err
	}
	return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
		items := sliceOfMaps(resp["data"])
		rows := make([][]string, 0, len(items))
		for _, m := range items {
			rows = append(rows, []string{str(m, "id"), str(m, "name"), str(m, "task"), str(m, "created_at")})
		}
		return output.Table(w, []string{"ID", "NAME", "TASK", "CREATED"}, rows)
	})
}

func cmdModel(ctx context.Context, g *globalOpts, args []string) error {
	if len(args) == 0 {
		return &client.UserError{Message: "usage: nebula model <register|versions|delete>"}
	}
	switch args[0] {
	case "register":
		return cmdModelRegister(ctx, g, args[1:])
	case "versions":
		if len(args) < 2 {
			return &client.UserError{Message: "usage: nebula model versions <model_id|name>"}
		}
		id, err := resolveModelID(ctx, g, args[1])
		if err != nil {
			return err
		}
		var resp map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/models/"+id+"/versions", nil, nil, &resp); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
			rows := make([][]string, 0)
			for _, v := range sliceOfMaps(resp["data"]) {
				rows = append(rows, []string{str(v, "id"), str(v, "version"), str(v, "status"), str(v, "format"), str(v, "quantization")})
			}
			return output.Table(w, []string{"ID", "VERSION", "STATUS", "FORMAT", "QUANT"}, rows)
		})
	case "delete":
		if len(args) < 2 {
			return &client.UserError{Message: "usage: nebula model delete <model_id|name>"}
		}
		id, err := resolveModelID(ctx, g, args[1])
		if err != nil {
			return err
		}
		if _, _, err := g.client.DoJSON(ctx, http.MethodDelete, "/v1/models/"+id, nil, nil, nil); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(g.stdout, "Deleted model %s\n", args[1])
		return nil
	default:
		return &client.UserError{Message: fmt.Sprintf("unknown model subcommand %q", args[0])}
	}
}

func cmdModelRegister(ctx context.Context, g *globalOpts, args []string) error {
	fs := newFlagSet(g, "model register")
	name := fs.String("name", "", "Model name (required)")
	ver := fs.String("version", "", "Model version (required)")
	task := fs.String("task", "chat", "Model task (chat|completion|embedding)")
	format := fs.String("format", "gguf", "Artifact format")
	if err := fs.Parse(args); err != nil {
		return &client.UserError{Message: err.Error()}
	}
	if fs.NArg() < 1 || *name == "" || *ver == "" {
		return &client.UserError{Message: "usage: nebula model register <file> --name <name> --version <version>"}
	}
	filePath := fs.Arg(0)
	checksum, size, err := client.ComputeSHA256(filePath)
	if err != nil {
		return &client.UserError{Message: fmt.Sprintf("read artifact %s: %v", filePath, err)}
	}

	modelID, err := resolveModelID(ctx, g, *name)
	if err != nil {
		var created map[string]any
		_, _, cerr := g.client.DoJSON(ctx, http.MethodPost, "/v1/models", nil, map[string]any{
			"name": *name,
			"task": *task,
		}, &created)
		if cerr != nil {
			return cerr
		}
		modelID = str(created, "id")
	}

	var verResp map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodPost, "/v1/models/"+modelID+"/versions", nil, map[string]any{
		"version":         *ver,
		"format":          *format,
		"checksum_sha256": checksum,
		"size_bytes":      size,
		"filename":        filepath.Base(filePath),
	}, &verResp); err != nil {
		return err
	}

	versionID := str(verResp, "id")
	if versionID == "" {
		versionID = str(verResp, "model_version_id")
	}
	if upload, ok := verResp["upload"].(map[string]any); ok && str(upload, "url") != "" {
		headers := map[string]string{}
		if h, ok := upload["headers"].(map[string]any); ok {
			for k, v := range h {
				headers[k] = fmt.Sprint(v)
			}
		}
		if err := g.client.UploadFile(ctx, str(upload, "url"), headers, filePath, output.IsTTY(os.Stderr)); err != nil {
			return err
		}
	}

	var fin map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodPost, "/v1/model-versions/"+versionID+"/finalize", nil, map[string]any{
		"checksum_sha256": checksum,
	}, &fin); err != nil {
		return err
	}
	return output.Print(g.stdout, g.output, fin, func(w io.Writer) error {
		_, _ = fmt.Fprintf(w, "Registered %s:%s (id: %s, status: %s, sha256: %s)\n",
			*name, *ver, versionID, str(fin, "status"), checksum[:12])
		return nil
	})
}

func cmdDeploy(ctx context.Context, g *globalOpts, args []string) error {
	fs := newFlagSet(g, "deploy")
	name := fs.String("name", "", "Deployment name")
	replicas := fs.Int("replicas", 1, "Desired replica count")
	cpu := fs.Int("cpu", 2000, "CPU request in millicores")
	memory := fs.Int("memory", 2048, "Memory request in MiB")
	gpu := fs.Int("gpu", 0, "GPU count")
	route := fs.String("route", "", "Optional public route name to create")
	wait := fs.Bool("wait", false, "Wait until the deployment reaches ready or failed")
	if err := fs.Parse(args); err != nil {
		return &client.UserError{Message: err.Error()}
	}
	if fs.NArg() < 1 {
		return &client.UserError{Message: "usage: nebula deploy <model:version|model_version_id> [flags]"}
	}
	ref := fs.Arg(0)
	versionID := ref
	if strings.Contains(ref, ":") {
		mName, mVer, _ := strings.Cut(ref, ":")
		mID, err := resolveModelID(ctx, g, mName)
		if err != nil {
			return err
		}
		var vList map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/models/"+mID+"/versions", nil, nil, &vList); err != nil {
			return err
		}
		found := ""
		for _, v := range sliceOfMaps(vList["data"]) {
			if str(v, "version") == mVer {
				found = str(v, "id")
				break
			}
		}
		if found == "" {
			return &client.APIError{Status: http.StatusNotFound, Code: "version_not_found", Message: fmt.Sprintf("version %q not found for model %q", mVer, mName)}
		}
		versionID = found
		if *name == "" {
			*name = strings.ReplaceAll(mName, ".", "-") + "-" + strings.ReplaceAll(mVer, ".", "-")
		}
	}
	if *name == "" {
		*name = "dep-" + shortCommit(versionID)
	}

	var dep map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodPost, "/v1/deployments", nil, map[string]any{
		"name":             *name,
		"model_version_id": versionID,
		"replicas":         *replicas,
		"resources": map[string]any{
			"cpu_milli":  *cpu,
			"memory_mib": *memory,
			"gpu_count":  *gpu,
		},
	}, &dep); err != nil {
		return err
	}

	depID := str(dep, "id")
	if *route != "" && depID != "" {
		if _, _, err := g.client.DoJSON(ctx, http.MethodPost, "/v1/routes", nil, map[string]any{
			"model_name": *route,
			"targets":    []map[string]any{{"deployment_id": depID, "weight": 100}},
		}, nil); err != nil {
			return err
		}
	}

	if *wait && depID != "" {
		dep, err := waitForDeployment(ctx, g, depID)
		if err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, dep, func(w io.Writer) error {
			_, _ = fmt.Fprintf(w, "Deployment %s (%s) state=%s ready=%s/%s\n",
				str(dep, "name"), depID, str(dep, "state"), str(dep, "ready_replicas"), str(dep, "desired_replicas"))
			return nil
		})
	}

	return output.Print(g.stdout, g.output, dep, func(w io.Writer) error {
		_, _ = fmt.Fprintf(w, "Created deployment %s (%s) state=%s\n", str(dep, "name"), depID, str(dep, "state"))
		return nil
	})
}

func waitForDeployment(ctx context.Context, g *globalOpts, id string) (map[string]any, error) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	lastState := ""
	for {
		var status map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/deployments/"+id+"/status", nil, nil, &status); err != nil {
			return nil, err
		}
		state := str(status, "state")
		if state != lastState {
			lastState = state
			_, _ = fmt.Fprintf(g.stderr, "deployment %s: %s (ready %s/%s)\n", id, state, str(status, "ready_replicas"), str(status, "desired_replicas"))
		}
		switch state {
		case "ready":
			return status, nil
		case "failed", "degraded":
			return status, &client.APIError{Status: http.StatusInternalServerError, Code: "deployment_" + state, Message: str(status, "state_message")}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func cmdDeployment(ctx context.Context, g *globalOpts, args []string) error {
	if len(args) == 0 {
		return &client.UserError{Message: "usage: nebula deployment <list|get|status|stop|start|delete>"}
	}
	switch args[0] {
	case "list":
		var resp map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/deployments", nil, nil, &resp); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
			rows := make([][]string, 0)
			for _, d := range sliceOfMaps(resp["data"]) {
				rows = append(rows, []string{
					str(d, "id"), str(d, "name"), str(d, "state"),
					fmt.Sprintf("%s/%s", str(d, "ready_replicas"), str(d, "desired_replicas")),
				})
			}
			return output.Table(w, []string{"ID", "NAME", "STATE", "READY"}, rows)
		})
	case "get":
		if len(args) < 2 {
			return &client.UserError{Message: "usage: nebula deployment get <id|name>"}
		}
		id, err := resolveDeploymentID(ctx, g, args[1])
		if err != nil {
			return err
		}
		var d map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/deployments/"+id, nil, nil, &d); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, d, nil)
	case "status":
		if len(args) < 2 {
			return &client.UserError{Message: "usage: nebula deployment status <id|name>"}
		}
		id, err := resolveDeploymentID(ctx, g, args[1])
		if err != nil {
			return err
		}
		var s map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/deployments/"+id+"/status", nil, nil, &s); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, s, func(w io.Writer) error {
			_, _ = fmt.Fprintf(w, "%s: state=%s ready=%s/%s reason=%s\n",
				str(s, "name"), str(s, "state"), str(s, "ready_replicas"), str(s, "desired_replicas"), str(s, "state_reason"))
			return nil
		})
	case "stop", "start":
		if len(args) < 2 {
			return &client.UserError{Message: fmt.Sprintf("usage: nebula deployment %s <id|name>", args[0])}
		}
		id, err := resolveDeploymentID(ctx, g, args[1])
		if err != nil {
			return err
		}
		var d map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodPost, "/v1/deployments/"+id+"/"+args[0], nil, nil, &d); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, d, func(w io.Writer) error {
			_, _ = fmt.Fprintf(w, "Deployment %s: state=%s\n", args[1], str(d, "state"))
			return nil
		})
	case "delete":
		if len(args) < 2 {
			return &client.UserError{Message: "usage: nebula deployment delete <id|name>"}
		}
		id, err := resolveDeploymentID(ctx, g, args[1])
		if err != nil {
			return err
		}
		if _, _, err := g.client.DoJSON(ctx, http.MethodDelete, "/v1/deployments/"+id, nil, nil, nil); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(g.stdout, "Deleted deployment %s\n", args[1])
		return nil
	default:
		return &client.UserError{Message: fmt.Sprintf("unknown deployment subcommand %q", args[0])}
	}
}

func cmdScale(ctx context.Context, g *globalOpts, args []string) error {
	fs := newFlagSet(g, "scale")
	replicas := fs.Int("replicas", -1, "Target replica count (required)")
	if err := fs.Parse(args); err != nil {
		return &client.UserError{Message: err.Error()}
	}
	if fs.NArg() < 1 || *replicas < 0 {
		return &client.UserError{Message: "usage: nebula scale <deployment> --replicas <N>"}
	}
	id, err := resolveDeploymentID(ctx, g, fs.Arg(0))
	if err != nil {
		return err
	}
	var resp map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodPost, "/v1/deployments/"+id+"/scale", nil, map[string]any{"replicas": *replicas}, &resp); err != nil {
		return err
	}
	return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
		_, _ = fmt.Fprintf(w, "Scaled %s to %d replicas\n", fs.Arg(0), *replicas)
		return nil
	})
}

func cmdRollback(ctx context.Context, g *globalOpts, args []string) error {
	fs := newFlagSet(g, "rollback")
	rev := fs.Int("revision", 0, "Revision number to roll back to (default: previous)")
	if err := fs.Parse(args); err != nil {
		return &client.UserError{Message: err.Error()}
	}
	if fs.NArg() < 1 {
		return &client.UserError{Message: "usage: nebula rollback <deployment> [--revision <N>]"}
	}
	id, err := resolveDeploymentID(ctx, g, fs.Arg(0))
	if err != nil {
		return err
	}
	body := map[string]any{}
	if *rev > 0 {
		body["revision"] = *rev
	}
	var resp map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodPost, "/v1/deployments/"+id+"/rollback", nil, body, &resp); err != nil {
		return err
	}
	return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
		_, _ = fmt.Fprintf(w, "Rolled back %s (generation %s)\n", fs.Arg(0), str(resp, "generation"))
		return nil
	})
}

func cmdLogs(ctx context.Context, g *globalOpts, args []string) error {
	fs := newFlagSet(g, "logs")
	follow := fs.Bool("f", false, "Stream logs via SSE")
	since := fs.String("since", "10m", "Lookback duration (e.g. 10m, 1h)")
	if err := fs.Parse(args); err != nil {
		return &client.UserError{Message: err.Error()}
	}
	if fs.NArg() < 1 {
		return &client.UserError{Message: "usage: nebula logs <deployment> [-f] [--since 10m]"}
	}
	id, err := resolveDeploymentID(ctx, g, fs.Arg(0))
	if err != nil {
		return err
	}
	q := url.Values{"since": {*since}}
	if *follow {
		q.Set("follow", "true")
		return g.client.StreamSSE(ctx, "/v1/deployments/"+id+"/logs", q, func(data string) error {
			_, _ = fmt.Fprintln(g.stdout, data)
			return nil
		})
	}
	var resp map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/deployments/"+id+"/logs", q, nil, &resp); err != nil {
		return err
	}
	return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
		for _, line := range sliceOfMaps(resp["data"]) {
			_, _ = fmt.Fprintf(w, "%s  %s\n", str(line, "time"), str(line, "line"))
		}
		return nil
	})
}

func cmdMetrics(ctx context.Context, g *globalOpts, args []string) error {
	fs := newFlagSet(g, "metrics")
	window := fs.String("window", "1h", "Time window (e.g. 15m, 1h, 24h)")
	if err := fs.Parse(args); err != nil {
		return &client.UserError{Message: err.Error()}
	}
	if fs.NArg() < 1 {
		return &client.UserError{Message: "usage: nebula metrics <deployment> [--window 1h]"}
	}
	id, err := resolveDeploymentID(ctx, g, fs.Arg(0))
	if err != nil {
		return err
	}
	q := url.Values{"window": {*window}}
	var resp map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/deployments/"+id+"/metrics", q, nil, &resp); err != nil {
		return err
	}
	return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
		_, _ = fmt.Fprintf(w, "Metrics for %s (window=%s, step=%s)\n\n", str(resp, "deployment"), str(resp, "window"), str(resp, "step"))
		series, _ := resp["series"].(map[string]any)
		rows := make([][]string, 0, len(series))
		for name, raw := range series {
			s, _ := raw.(map[string]any)
			pts := extractValues(s["points"])
			last := "-"
			if len(pts) > 0 {
				last = fmt.Sprintf("%.2f %s", pts[len(pts)-1], str(s, "unit"))
			}
			rows = append(rows, []string{name, output.Sparkline(pts), last})
		}
		return output.Table(w, []string{"SERIES", "TREND", "LATEST"}, rows)
	})
}

func cmdRollout(ctx context.Context, g *globalOpts, args []string) error {
	if len(args) == 0 {
		return &client.UserError{Message: "usage: nebula rollout <list|start|status|pause|resume|promote|abort>"}
	}
	switch args[0] {
	case "list":
		var resp map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/rollouts", nil, nil, &resp); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
			rows := make([][]string, 0)
			for _, r := range sliceOfMaps(resp["data"]) {
				rows = append(rows, []string{str(r, "id"), str(r, "state"), str(r, "current_step"), str(r, "reason")})
			}
			return output.Table(w, []string{"ID", "STATE", "STEP", "REASON"}, rows)
		})
	case "start":
		fs := newFlagSet(g, "rollout start")
		canary := fs.String("canary", "", "Canary deployment ID or name (required)")
		stepsRaw := fs.String("steps", "10,25,50,100", "Comma-separated traffic weight steps")
		if err := fs.Parse(args[1:]); err != nil {
			return &client.UserError{Message: err.Error()}
		}
		if fs.NArg() < 1 || *canary == "" {
			return &client.UserError{Message: "usage: nebula rollout start <route> --canary <deployment> [--steps 10,25,50,100]"}
		}
		steps := make([]int, 0)
		for _, p := range strings.Split(*stepsRaw, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(p))
			if err != nil {
				return &client.UserError{Message: fmt.Sprintf("invalid step %q", p)}
			}
			steps = append(steps, n)
		}
		var resp map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodPost, "/v1/rollouts", nil, map[string]any{
			"route":  fs.Arg(0),
			"canary": *canary,
			"steps":  steps,
		}, &resp); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
			_, _ = fmt.Fprintf(w, "Started rollout %s (state=%s)\n", str(resp, "id"), str(resp, "state"))
			return nil
		})
	case "status":
		if len(args) < 2 {
			return &client.UserError{Message: "usage: nebula rollout status <id>"}
		}
		var resp map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/rollouts/"+args[1], nil, nil, &resp); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, resp, nil)
	case "pause", "resume", "promote", "abort":
		if len(args) < 2 {
			return &client.UserError{Message: fmt.Sprintf("usage: nebula rollout %s <id>", args[0])}
		}
		var resp map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodPost, "/v1/rollouts/"+args[1]+"/"+args[0], nil, nil, &resp); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
			_, _ = fmt.Fprintf(w, "Rollout %s: %s (state=%s)\n", args[1], args[0], str(resp, "state"))
			return nil
		})
	default:
		return &client.UserError{Message: fmt.Sprintf("unknown rollout subcommand %q", args[0])}
	}
}

func cmdRoute(ctx context.Context, g *globalOpts, args []string) error {
	if len(args) == 0 {
		args = []string{"list"}
	}
	switch args[0] {
	case "list":
		var resp map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/routes", nil, nil, &resp); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
			rows := make([][]string, 0)
			for _, r := range sliceOfMaps(resp["data"]) {
				rows = append(rows, []string{str(r, "id"), str(r, "model_name"), str(r, "policy")})
			}
			return output.Table(w, []string{"ID", "MODEL_NAME", "POLICY"}, rows)
		})
	case "get":
		if len(args) < 2 {
			return &client.UserError{Message: "usage: nebula route get <id>"}
		}
		var resp map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/routes/"+args[1], nil, nil, &resp); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, resp, nil)
	case "delete":
		if len(args) < 2 {
			return &client.UserError{Message: "usage: nebula route delete <id>"}
		}
		if _, _, err := g.client.DoJSON(ctx, http.MethodDelete, "/v1/routes/"+args[1], nil, nil, nil); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(g.stdout, "Deleted route %s\n", args[1])
		return nil
	default:
		return &client.UserError{Message: fmt.Sprintf("unknown route subcommand %q", args[0])}
	}
}

func cmdExperiment(ctx context.Context, g *globalOpts, args []string) error {
	if len(args) == 0 {
		args = []string{"list"}
	}
	switch args[0] {
	case "list":
		var resp map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/experiments", nil, nil, &resp); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
			rows := make([][]string, 0)
			for _, e := range sliceOfMaps(resp["data"]) {
				rows = append(rows, []string{str(e, "id"), str(e, "name"), str(e, "state")})
			}
			return output.Table(w, []string{"ID", "NAME", "STATE"}, rows)
		})
	case "results":
		if len(args) < 2 {
			return &client.UserError{Message: "usage: nebula experiment results <id>"}
		}
		var resp map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/experiments/"+args[1]+"/results", nil, nil, &resp); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, resp, nil)
	case "stop":
		if len(args) < 2 {
			return &client.UserError{Message: "usage: nebula experiment stop <id>"}
		}
		var resp map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodPost, "/v1/experiments/"+args[1]+"/stop", nil, nil, &resp); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, resp, nil)
	default:
		return &client.UserError{Message: fmt.Sprintf("unknown experiment subcommand %q", args[0])}
	}
}

func cmdUsage(ctx context.Context, g *globalOpts, args []string) error {
	fs := newFlagSet(g, "usage")
	from := fs.String("from", "", "Start timestamp (RFC3339)")
	to := fs.String("to", "", "End timestamp (RFC3339)")
	groupBy := fs.String("group-by", "", "Grouping: deployment|api_key|hour")
	if err := fs.Parse(args); err != nil {
		return &client.UserError{Message: err.Error()}
	}
	q := url.Values{}
	if *from != "" {
		q.Set("from", *from)
	}
	if *to != "" {
		q.Set("to", *to)
	}
	if *groupBy != "" {
		q.Set("group_by", *groupBy)
	}
	var resp map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/usage", q, nil, &resp); err != nil {
		return err
	}
	return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
		rows := make([][]string, 0)
		for _, u := range sliceOfMaps(resp["data"]) {
			rows = append(rows, []string{str(u, "group"), str(u, "requests"), str(u, "prompt_tokens"), str(u, "completion_tokens")})
		}
		return output.Table(w, []string{"GROUP", "REQUESTS", "PROMPT_TOKENS", "COMPLETION_TOKENS"}, rows)
	})
}

func cmdCosts(ctx context.Context, g *globalOpts, args []string) error {
	fs := newFlagSet(g, "costs")
	from := fs.String("from", "", "Start timestamp (RFC3339)")
	to := fs.String("to", "", "End timestamp (RFC3339)")
	groupBy := fs.String("group-by", "", "Grouping: deployment|api_key|hour")
	if err := fs.Parse(args); err != nil {
		return &client.UserError{Message: err.Error()}
	}
	q := url.Values{}
	if *from != "" {
		q.Set("from", *from)
	}
	if *to != "" {
		q.Set("to", *to)
	}
	if *groupBy != "" {
		q.Set("group_by", *groupBy)
	}
	var resp map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/costs", q, nil, &resp); err != nil {
		return err
	}
	return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
		total, _ := resp["total"].(map[string]any)
		_, _ = fmt.Fprintf(w, "Total estimated cost: %s micros %s (basis: %s)\n",
			str(total, "micros"), str(total, "currency"), str(resp, "basis"))
		if assumptions, ok := resp["assumptions"].([]any); ok && len(assumptions) > 0 {
			_, _ = fmt.Fprintln(w, "\nAssumptions:")
			for _, a := range assumptions {
				_, _ = fmt.Fprintf(w, "  - %v\n", a)
			}
		}
		return nil
	})
}

func cmdAudit(ctx context.Context, g *globalOpts, args []string) error {
	fs := newFlagSet(g, "audit")
	action := fs.String("action", "", "Filter by action")
	resType := fs.String("resource-type", "", "Filter by resource type")
	limit := fs.Int("limit", 50, "Max entries")
	if err := fs.Parse(args); err != nil {
		return &client.UserError{Message: err.Error()}
	}
	q := url.Values{"limit": {strconv.Itoa(*limit)}}
	if *action != "" {
		q.Set("action", *action)
	}
	if *resType != "" {
		q.Set("resource_type", *resType)
	}
	var resp map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/audit-logs", q, nil, &resp); err != nil {
		return err
	}
	return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
		rows := make([][]string, 0)
		for _, a := range sliceOfMaps(resp["data"]) {
			rows = append(rows, []string{str(a, "created_at"), str(a, "action"), str(a, "resource_type"), str(a, "actor_label")})
		}
		return output.Table(w, []string{"TIME", "ACTION", "RESOURCE", "ACTOR"}, rows)
	})
}

func cmdNodes(ctx context.Context, g *globalOpts) error {
	var resp map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/nodes", nil, nil, &resp); err != nil {
		return err
	}
	return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
		rows := make([][]string, 0)
		for _, n := range sliceOfMaps(resp["data"]) {
			rows = append(rows, []string{str(n, "name"), str(n, "ready"), str(n, "cpu_capacity_milli"), str(n, "memory_capacity_mib"), str(n, "gpu_capacity")})
		}
		return output.Table(w, []string{"NAME", "READY", "CPU_MILLI", "MEM_MIB", "GPU"}, rows)
	})
}

func cmdKeys(ctx context.Context, g *globalOpts, args []string) error {
	if len(args) == 0 {
		return &client.UserError{Message: "usage: nebula keys <list|create|revoke>"}
	}
	switch args[0] {
	case "list":
		var resp map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/api-keys", nil, nil, &resp); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
			rows := make([][]string, 0)
			for _, k := range sliceOfMaps(resp["data"]) {
				rows = append(rows, []string{str(k, "id"), str(k, "name"), str(k, "prefix"), joinSlice(k["scopes"])})
			}
			return output.Table(w, []string{"ID", "NAME", "PREFIX", "SCOPES"}, rows)
		})
	case "create":
		fs := newFlagSet(g, "keys create")
		name := fs.String("name", "", "Key name (required)")
		scopesRaw := fs.String("scopes", "inference:invoke", "Comma-separated scopes")
		priority := fs.String("priority", "NORMAL", "Priority class: LOW|NORMAL|HIGH")
		if err := fs.Parse(args[1:]); err != nil {
			return &client.UserError{Message: err.Error()}
		}
		if *name == "" {
			return &client.UserError{Message: "--name is required"}
		}
		scopes := make([]string, 0)
		for _, s := range strings.Split(*scopesRaw, ",") {
			if t := strings.TrimSpace(s); t != "" {
				scopes = append(scopes, t)
			}
		}
		var resp map[string]any
		if _, _, err := g.client.DoJSON(ctx, http.MethodPost, "/v1/api-keys", nil, map[string]any{
			"name":     *name,
			"scopes":   scopes,
			"priority": *priority,
		}, &resp); err != nil {
			return err
		}
		return output.Print(g.stdout, g.output, resp, func(w io.Writer) error {
			_, _ = fmt.Fprintf(w, "Created key %s (prefix: %s)\nSecret (shown once): %s\n",
				str(resp, "id"), str(resp, "prefix"), str(resp, "key"))
			return nil
		})
	case "revoke":
		if len(args) < 2 {
			return &client.UserError{Message: "usage: nebula keys revoke <id>"}
		}
		if _, _, err := g.client.DoJSON(ctx, http.MethodDelete, "/v1/api-keys/"+args[1], nil, nil, nil); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(g.stdout, "Revoked key %s\n", args[1])
		return nil
	default:
		return &client.UserError{Message: fmt.Sprintf("unknown keys subcommand %q", args[0])}
	}
}

func cmdCompletion(g *globalOpts, args []string) error {
	if len(args) < 1 {
		return &client.UserError{Message: "usage: nebula completion <bash|zsh|fish|powershell>"}
	}
	switch args[0] {
	case "bash":
		_, _ = fmt.Fprintln(g.stdout, `_nebula_completions() { COMPREPLY=( $(compgen -W "login logout whoami models model deploy deployment logs metrics scale rollback rollout route experiment usage costs audit nodes keys completion version" -- "${COMP_WORDS[COMP_CWORD]}") ); }
complete -F _nebula_completions nebula`)
	case "zsh":
		_, _ = fmt.Fprintln(g.stdout, `#compdef nebula
_nebula() { compadd login logout whoami models model deploy deployment logs metrics scale rollback rollout route experiment usage costs audit nodes keys completion version }
_nebula`)
	case "fish":
		_, _ = fmt.Fprintln(g.stdout, `complete -c nebula -f -a "login logout whoami models model deploy deployment logs metrics scale rollback rollout route experiment usage costs audit nodes keys completion version"`)
	case "powershell":
		_, _ = fmt.Fprintln(g.stdout, `Register-ArgumentCompleter -Native -CommandName nebula -ScriptBlock { param($wordToComplete) @('login','logout','whoami','models','model','deploy','deployment','logs','metrics','scale','rollback','rollout','route','experiment','usage','costs','audit','nodes','keys','completion','version') | Where-Object { $_ -like "$wordToComplete*" } }`)
	default:
		return &client.UserError{Message: fmt.Sprintf("unsupported shell %q", args[0])}
	}
	return nil
}

func resolveModelID(ctx context.Context, g *globalOpts, ref string) (string, error) {
	if looksLikeUUID(ref) {
		return ref, nil
	}
	var resp map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/models/registry", url.Values{"limit": {"200"}}, nil, &resp); err != nil {
		return "", err
	}
	for _, m := range sliceOfMaps(resp["data"]) {
		if str(m, "name") == ref {
			return str(m, "id"), nil
		}
	}
	return "", &client.APIError{Status: http.StatusNotFound, Code: "model_not_found", Message: fmt.Sprintf("model %q not found", ref)}
}

func resolveDeploymentID(ctx context.Context, g *globalOpts, ref string) (string, error) {
	if looksLikeUUID(ref) {
		return ref, nil
	}
	var resp map[string]any
	if _, _, err := g.client.DoJSON(ctx, http.MethodGet, "/v1/deployments", url.Values{"limit": {"200"}}, nil, &resp); err != nil {
		return "", err
	}
	for _, d := range sliceOfMaps(resp["data"]) {
		if str(d, "name") == ref {
			return str(d, "id"), nil
		}
	}
	return "", &client.APIError{Status: http.StatusNotFound, Code: "deployment_not_found", Message: fmt.Sprintf("deployment %q not found", ref)}
}

func looksLikeUUID(s string) bool {
	return len(s) == 36 && strings.Count(s, "-") == 4
}

func str(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	switch t := v.(type) {
	case string:
		return t
	case json.Number:
		return t.String()
	case float64:
		if t == float64(int64(t)) {
			return strconv.FormatInt(int64(t), 10)
		}
		return strconv.FormatFloat(t, 'f', -1, 64)
	default:
		return fmt.Sprint(t)
	}
}

func joinSlice(v any) string {
	arr, ok := v.([]any)
	if !ok {
		return ""
	}
	out := make([]string, 0, len(arr))
	for _, item := range arr {
		out = append(out, fmt.Sprint(item))
	}
	return strings.Join(out, ",")
}

func sliceOfMaps(v any) []map[string]any {
	arr, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]map[string]any, 0, len(arr))
	for _, item := range arr {
		if m, ok := item.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

func extractValues(v any) []float64 {
	arr, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]float64, 0, len(arr))
	for _, item := range arr {
		switch pt := item.(type) {
		case map[string]any:
			if fv, ok := pt["value"].(float64); ok {
				out = append(out, fv)
			} else if sv, ok := pt["value"].(string); ok {
				if fv, err := strconv.ParseFloat(sv, 64); err == nil {
					out = append(out, fv)
				}
			}
		case []any:
			if len(pt) >= 2 {
				if sv, ok := pt[1].(string); ok {
					if fv, err := strconv.ParseFloat(sv, 64); err == nil {
						out = append(out, fv)
					}
				}
			}
		}
	}
	return out
}
