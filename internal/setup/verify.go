package setup

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/bbockelm/tapis-gahp/internal/runnerapp"
	"github.com/bbockelm/tapis-gahp/tapis"
)

// Check is one verification result.
type Check struct {
	Name   string
	OK     bool
	Detail string
	// Fix says what to do when the check failed.
	Fix string
}

// Verify checks, without changing anything, that the system and app are
// usable by tapis_gahp: the system runs plain batch jobs, Tapis can log in
// to it as the user, and the app exists at this version with its archive.
func Verify(ctx context.Context, c *tapis.Client, o Options) []Check {
	o.Defaults()
	var out []Check
	setupCmd := "htcondor-tapis setup --from <public system> --root <scratch>"

	var sys map[string]any
	err := c.Call(ctx, http.MethodGet, "/v3/systems/"+url.PathEscape(o.System), nil, &sys)
	switch {
	case tapis.IsNotFound(err):
		out = append(out, Check{Name: "system " + o.System, Detail: "does not exist (or is not visible to " + o.User + ")", Fix: setupCmd})
		return out
	case err != nil:
		out = append(out, Check{Name: "system " + o.System, Detail: err.Error(), Fix: "check the tenant URL and network"})
		return out
	}
	o.RootDir, _ = sys["rootDir"].(string)
	if err := checkSystem(sys, &o); err != nil {
		out = append(out, Check{Name: "system " + o.System, Detail: err.Error(), Fix: setupCmd + " --system <new id>"})
	} else {
		out = append(out, Check{Name: "system " + o.System, OK: true, Detail: fmt.Sprintf("host %v, rootDir %s, ZIP runtime, batch scheduler %v", sys["host"], o.RootDir, sys["batchScheduler"])})
	}

	if _, err := c.ListFiles(ctx, o.System, ""); err != nil {
		fix := "check that your account on the host exists (log in once over SSH)"
		if missingCredential(err) {
			fix = setupCmd + " (creates your SSH credential; the system's defaultAuthnMethod must be TMS_KEYS)"
		}
		out = append(out, Check{Name: "login to " + o.System, Detail: err.Error(), Fix: fix})
	} else {
		out = append(out, Check{Name: "login to " + o.System, OK: true, Detail: "Tapis lists " + o.RootDir + " as " + o.User})
	}

	app, err := c.GetApp(ctx, o.App, runnerapp.Version)
	if err != nil {
		out = append(out, Check{Name: "app " + o.App + " " + runnerapp.Version, Detail: err.Error(), Fix: "htcondor-tapis app register --system " + o.System})
		return out
	}
	var problems []string
	if app.Runtime != "" && app.Runtime != "ZIP" {
		problems = append(problems, "runtime is "+app.Runtime+", not ZIP")
	}
	if sysID := app.JobAttributes.ExecSystemID; sysID != "" && sysID != o.System {
		problems = append(problems, "its execSystemId is "+sysID)
	}
	if img := strings.TrimPrefix(app.ContainerImage, "tapis://"+o.System+"/"); img != app.ContainerImage {
		if _, err := c.ListFiles(ctx, o.System, img); err != nil {
			problems = append(problems, "its archive "+img+" is missing on "+o.System)
		}
	} else if !strings.HasPrefix(app.ContainerImage, "tapis://") {
		problems = append(problems, "its containerImage "+app.ContainerImage+" is not a tapis:// path")
	}
	if len(problems) > 0 {
		out = append(out, Check{Name: "app " + o.App + " " + runnerapp.Version, Detail: strings.Join(problems, "; "), Fix: "htcondor-tapis app register --system " + o.System + " --app <new id>"})
	} else {
		out = append(out, Check{Name: "app " + o.App + " " + runnerapp.Version, OK: true, Detail: "archive " + path.Base(app.ContainerImage)})
	}
	return out
}
