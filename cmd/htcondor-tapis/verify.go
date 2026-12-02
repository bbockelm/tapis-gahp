package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/htcondor/golang-htcondor/config"

	"github.com/bbockelm/golang-gahp/blah"

	"github.com/bbockelm/tapis-gahp/internal/runnerapp"
	"github.com/bbockelm/tapis-gahp/internal/setup"
)

// verifyCmd checks, changing nothing, that a user's jobs can run: the
// credential, the system, the login to it, the app, and the HTCondor
// configuration that points tapis_gahp at them.
func verifyCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	sc := addSetupClientFlags(fs)
	system := fs.String("system", "", "execution system (default: the one htcondor-tapis setup made, else TAPIS_GAHP_EXEC_SYSTEM)")
	app := fs.String("app", "", "runner app (default: the one htcondor-tapis setup made, else TAPIS_GAHP_APP_ID, else htcondor-runner-<you>)")
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, `usage: htcondor-tapis verify [flags]

Checks, without changing anything, that tapis_gahp can run your jobs: your
credential, the execution system, Tapis's login to it, the runner app, and
the HTCondor configuration. Each failure says how to fix it.

flags:`)
		fs.PrintDefaults()
	}
	_ = fs.Parse(args)

	var checks []setup.Check
	add := func(c setup.Check) { checks = append(checks, c) }

	// The HTCondor configuration, as tapis_gahp reads it.
	cfg, cfgErr := config.NewWithOptions(config.ConfigOptions{Subsystem: "TAPIS_GAHP"})
	get := func(name string) string {
		if cfgErr != nil {
			return ""
		}
		v, _ := cfg.Get(name)
		return strings.TrimSpace(v)
	}
	c, base, user, _, err := sc.client(ctx)
	if err != nil {
		add(setup.Check{Name: "credential", Detail: err.Error(), Fix: "htcondor-tapis login"})
		return report(checks)
	}
	if c.Tokens != nil {
		tctx, cancel := context.WithTimeout(ctx, time.Minute)
		_, err := c.Tokens.Token(tctx)
		cancel()
		if err != nil {
			add(setup.Check{Name: "credential", Detail: err.Error(), Fix: "htcondor-tapis login"})
			return report(checks)
		}
	}
	add(setup.Check{Name: "credential", OK: true, Detail: fmt.Sprintf("%s on %s", user, base)})

	// What to check: the flags, else what setup made for this tenant, else
	// the HTCondor configuration's defaults.
	if rec, ok := setup.LoadRecord(setup.RecordPath()); ok && rec.For(base) {
		if *system == "" {
			*system = rec.System
			if *app == "" {
				*app = rec.App
			}
		}
	}
	if *system == "" {
		*system = get("TAPIS_GAHP_EXEC_SYSTEM")
	}
	if *app == "" {
		*app = get("TAPIS_GAHP_APP_ID")
	}

	if *system == "" {
		add(setup.Check{Name: "system", Detail: "no system named, and htcondor-tapis setup has not been run here", Fix: "htcondor-tapis setup, or htcondor-tapis verify --system <id>"})
		return report(checks)
	}
	for _, ch := range setup.Verify(ctx, c, setup.Options{User: user, System: *system, App: *app}) {
		add(ch)
	}

	// HTCondor: is the GAHP wired up, and pointed at what was just checked?
	if cfgErr != nil {
		add(setup.Check{Name: "HTCondor configuration", Detail: cfgErr.Error(), Fix: "run on the access point, or set CONDOR_CONFIG"})
		return report(checks)
	}
	gahp := get("TAPIS_GAHP")
	const gahpFix = "install the tapis-gahp package, or set TAPIS_GAHP = /usr/libexec/condor/tapis_gahp"
	if gahp == "" {
		add(setup.Check{Name: "TAPIS_GAHP", Detail: "not set in the HTCondor configuration", Fix: gahpFix})
	} else if st, err := os.Stat(gahp); err != nil || st.Mode()&0o111 == 0 {
		add(setup.Check{Name: "TAPIS_GAHP", Detail: gahp + " is not an executable", Fix: gahpFix})
	} else {
		add(setup.Check{Name: "TAPIS_GAHP", OK: true, Detail: gahp})
	}
	var mismatch []string
	if v := get("TAPIS_GAHP_BASE_URL"); v != "" && strings.TrimRight(v, "/") != strings.TrimRight(base, "/") {
		mismatch = append(mismatch, "TAPIS_GAHP_BASE_URL is "+v+", the credential is for "+base)
	}
	if v := setup.Expand(get("TAPIS_GAHP_EXEC_SYSTEM"), user); v != "" && v != *system {
		mismatch = append(mismatch, "TAPIS_GAHP_EXEC_SYSTEM is "+v)
	}
	appID := *app
	if appID == "" {
		appID = "htcondor-runner-" + user
	}
	if v := setup.Expand(get("TAPIS_GAHP_APP_ID"), user); v != "" && v != appID {
		mismatch = append(mismatch, "TAPIS_GAHP_APP_ID is "+v)
	}
	if v := get("TAPIS_GAHP_APP_VERSION"); v != "" && v != runnerapp.Version {
		mismatch = append(mismatch, "TAPIS_GAHP_APP_VERSION is "+v+", this release registers "+runnerapp.Version)
	}
	// The administrator's defaults only matter to jobs that leave out the
	// +remote_Tapis attributes; a difference is worth knowing, not a failure.
	if len(mismatch) > 0 {
		fmt.Fprintln(os.Stderr, "note: jobs without +remote_Tapis attributes would use the administrator's defaults:", strings.Join(mismatch, "; "))
	}
	for _, w := range blah.IdentityWarnings(cfg.Get) {
		fmt.Fprintln(os.Stderr, "warning:", w)
	}
	return report(checks)
}

func report(checks []setup.Check) error {
	failed := 0
	for _, ch := range checks {
		if ch.OK {
			fmt.Printf("ok    %s: %s\n", ch.Name, ch.Detail)
			continue
		}
		failed++
		fmt.Printf("FAIL  %s: %s\n", ch.Name, ch.Detail)
		if ch.Fix != "" {
			fmt.Printf("      fix: %s\n", ch.Fix)
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d checks failed", failed, len(checks))
	}
	return nil
}
