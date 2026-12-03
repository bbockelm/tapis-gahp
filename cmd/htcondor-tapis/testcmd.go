package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/htcondor/golang-htcondor/config"

	"github.com/bbockelm/golang-gahp/blah"
	"github.com/bbockelm/golang-gahp/client"

	"github.com/bbockelm/tapis-gahp/internal/setup"
)

// The test job: it reports where it ran, and turns its input into an
// output, so files are checked both ways.
const testScript = `#!/bin/sh
echo "ran on $(hostname) at $(date -u +%FT%TZ)"
echo "slurm job ${SLURM_JOB_ID:-?} in ${SLURM_JOB_PARTITION:-?}, account ${SLURM_JOB_ACCOUNT:-?}"
cpus=$(grep Cpus_allowed_list /proc/self/status 2>/dev/null | cut -f2)
echo "cpus: slurm ${SLURM_CPUS_ON_NODE:-?} on this node (${SLURM_NTASKS:-?} tasks), usable ${cpus:-?}, nproc $(nproc) (OMP_NUM_THREADS=${OMP_NUM_THREADS:-unset})"
mem=
cg=$(sed -n 's/^0:://p' /proc/self/cgroup 2>/dev/null)
if [ -n "$cg" ] && [ -r "/sys/fs/cgroup$cg/memory.max" ]; then
	mem=$(cat "/sys/fs/cgroup$cg/memory.max")
else
	cg=$(sed -n 's/^[0-9]*:memory://p' /proc/self/cgroup 2>/dev/null)
	[ -n "$cg" ] && mem=$(cat "/sys/fs/cgroup/memory$cg/memory.limit_in_bytes" 2>/dev/null)
fi
echo "memory: slurm ${SLURM_MEM_PER_NODE:-?} MB per node, cgroup limit ${mem:-?} bytes"
tr a-z A-Z < input.txt > result.txt
`

const testInput = "sent from the access point\n"

// testCmd runs one small job through tapis_gahp, driving the GAHP itself
// over the GAHP protocol as the gridmanager would, and reports each step.
func testCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("test", flag.ExitOnError)
	sc := addSetupClientFlags(fs)
	system := fs.String("system", "", "execution system (default: the one htcondor-tapis setup made)")
	app := fs.String("app", "", "runner app (default: the one htcondor-tapis setup made)")
	queue := fs.String("queue", "", "logical queue (default: the system's default)")
	project := fs.String("project", "", "allocation charge code, sbatch --account (needed if you have more than one)")
	runtime := fs.Duration("runtime", 5*time.Minute, "the job's batch run time (the allocation is charged for what it uses)")
	cpus := fs.Int("cpus", 0, "cores per node to ask for (default: Tapis's, one)")
	gahpPath := fs.String("gahp", "", "tapis_gahp to run (default: TAPIS_GAHP from the HTCondor configuration, else /usr/libexec/condor/tapis_gahp)")
	timeout := fs.Duration("timeout", 2*time.Hour, "give up (and remove the job) after this long, queue wait included")
	keep := fs.Bool("keep", false, "keep the test's directory and GAHP log")
	fork := fs.Bool("fork", false, "run the job as a Tapis FORK job, on the host's login node outside the batch scheduler: no allocation is charged")
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, `usage: htcondor-tapis test [flags]

Runs one small job through tapis_gahp, as HTCondor would: it starts the
GAHP, submits a job that reports where it ran and turns an input file into
an output file, follows it through the queue, and checks what comes back.
No HTCondor daemon is involved. The job uses a little of your allocation;
Ctrl-C removes it.

flags:`)
		fs.PrintDefaults()
	}
	_ = fs.Parse(args)
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	start := time.Now()
	step := func(format string, a ...any) {
		fmt.Printf("[%6s] %s\n", time.Since(start).Truncate(time.Second), fmt.Sprintf(format, a...))
	}

	// 1. Credential.
	c, base, user, cred, err := sc.client(ctx)
	if err != nil {
		return err
	}
	if c.Tokens != nil {
		if _, err := c.Tokens.Token(ctx); err != nil {
			return fmt.Errorf("credential: %w (run `htcondor-tapis login`)", err)
		}
	}
	step("credential: %s on %s", user, base)

	// 2. What to run on.
	if rec, ok := setup.LoadRecord(setup.RecordPath()); ok && rec.For(base) {
		if *system == "" {
			*system = rec.System
			if *app == "" {
				*app = rec.App
			}
		}
	}
	if *system == "" {
		return errors.New("no system: run `htcondor-tapis setup` first, or give --system")
	}
	if *app == "" {
		*app = "htcondor-runner-" + user
	}
	step("system %s, app %s", *system, *app)

	// 3. The GAHP.
	gahp := *gahpPath
	if gahp == "" {
		if cfg, err := config.NewWithOptions(config.ConfigOptions{Subsystem: "TAPIS_GAHP"}); err == nil {
			if v, ok := cfg.Get("TAPIS_GAHP"); ok {
				gahp = strings.TrimSpace(v)
			}
		}
	}
	if gahp == "" {
		gahp = "/usr/libexec/condor/tapis_gahp"
		if self, err := os.Executable(); err == nil {
			if sib := filepath.Join(filepath.Dir(self), "tapis_gahp"); fileExists(sib) && !fileExists(gahp) {
				gahp = sib
			}
		}
	}
	dir, err := os.MkdirTemp("", "htcondor-tapis-test-")
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if ok && !*keep {
			os.RemoveAll(dir)
		} else {
			fmt.Printf("test directory and GAHP log kept in %s\n", dir)
		}
	}()
	gahpLog := filepath.Join(dir, "tapis_gahp.log")
	proc := exec.Command(gahp)
	proc.Env = append(os.Environ(),
		"TAPIS_GAHP_STATE_DIR="+filepath.Join(dir, "state"),
		"TAPIS_GAHP_STATUS_CACHE_TTL=5",
		"TAPIS_GAHP_LOG="+gahpLog,
		"TAPIS_GAHP_DEBUG=true",
	)
	stdin, err := proc.StdinPipe()
	if err != nil {
		return err
	}
	stdout, err := proc.StdoutPipe()
	if err != nil {
		return err
	}
	proc.Stderr = os.Stderr
	if err := proc.Start(); err != nil {
		return fmt.Errorf("starting %s: %w (give --gahp)", gahp, err)
	}
	defer func() { _ = stdin.Close(); _ = proc.Wait() }()
	gc, err := client.New(ctx, stdout, stdin, client.Options{PollInterval: 2 * time.Second})
	if err != nil {
		return fmt.Errorf("talking to %s: %w", gahp, err)
	}
	defer gc.Close()
	bc := &blah.Client{Client: gc}
	version := "version unknown"
	if out, err := exec.Command(gahp, "--version").Output(); err == nil {
		version = strings.TrimSpace(string(out))
	}
	step("started %s (%s)", gahp, version)
	if err := bc.Ping(ctx, "tapis"); err != nil {
		return fmt.Errorf("ping: %w", err)
	}
	step("ping: ok")

	// 4. The job.
	if err := os.WriteFile(filepath.Join(dir, "test.sh"), []byte(testScript), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "input.txt"), []byte(testInput), 0o644); err != nil {
		return err
	}
	host, _ := os.Hostname()
	ad := classad.New()
	set := func(k, v string) { ad.InsertAttrString(k, v) }
	set("gridtype", "tapis")
	set("Cmd", filepath.Join(dir, "test.sh"))
	set("Iwd", dir)
	set("Out", filepath.Join(dir, "test.out"))
	set("Err", filepath.Join(dir, "test.err"))
	set("TransferInput", "input.txt")
	set("TransferOutput", "result.txt")
	set("JobDirectory", fmt.Sprintf("home_bl_htcondor-tapis-test_%s_%d_%d", host, os.Getpid(), time.Now().Unix()))
	ad.InsertAttr("BatchRuntime", int64(runtime.Seconds()))
	if *queue != "" {
		set("Queue", *queue)
	}
	if *project != "" {
		set("BatchProject", *project)
	}
	if *cpus > 0 {
		ad.InsertAttr("RequestCpus", int64(*cpus))
	}
	if *fork {
		set("TapisJobType", "FORK")
	}
	set("TapisBaseUrl", base)
	set("TapisExecSystemId", *system)
	set("TapisAppId", *app)
	// What a job's +remote_ attributes would carry.
	for k, v := range cred.Attrs {
		set(k, v)
	}
	id, err := bc.Submit(ctx, ad)
	if err != nil {
		return fmt.Errorf("submit: %w", err)
	}
	shortID, _, _ := strings.Cut(id, "?") // the rest names the tenant and credential
	step("submitted: %s", shortID)
	removed := false
	defer func() {
		if !removed && !ok {
			rctx, rcancel := context.WithTimeout(context.Background(), time.Minute)
			defer rcancel()
			if err := bc.Cancel(rctx, id); err == nil {
				fmt.Println("removed the test job")
			}
		}
	}()

	// 5. Follow it.
	names := map[int64]string{1: "idle (queued)", 2: "running", 3: "removed", 4: "completed", 5: "held"}
	last := ""
	for {
		st, err := bc.Status(ctx, id)
		if err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("gave up after %v: %w", *timeout, ctx.Err())
			}
			step("status: %v (retrying)", err)
		} else {
			code, _ := st.EvaluateAttrInt("JobStatus")
			tapisState, _ := st.EvaluateAttrString("TapisStatus")
			now := names[code]
			if tapisState != "" {
				now += ", Tapis " + tapisState
			}
			if now != last {
				step("%s", now)
				last = now
			}
			switch code {
			case 4:
				exit, _ := st.EvaluateAttrInt("ExitCode")
				out, _ := os.ReadFile(filepath.Join(dir, "test.out"))
				res, _ := os.ReadFile(filepath.Join(dir, "result.txt"))
				fmt.Print(indent(string(out)))
				if exit != 0 {
					return fmt.Errorf("the test job exited with %d; stderr:\n%s", exit, readFile(filepath.Join(dir, "test.err")))
				}
				if string(res) != strings.ToUpper(testInput) {
					return fmt.Errorf("the output file did not come back as expected: %q", res)
				}
				step("outputs back and correct; test passed")
				ok, removed = true, true
				return nil
			case 5:
				reason, _ := st.EvaluateAttrString("HoldReason")
				return fmt.Errorf("the test job was held: %s", reason)
			case 3:
				removed = true
				return errors.New("the test job was removed")
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("gave up after %v: %w", *timeout, ctx.Err())
		case <-time.After(10 * time.Second):
		}
	}
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

func readFile(p string) string {
	b, _ := os.ReadFile(p)
	return string(b)
}

func indent(s string) string {
	var b strings.Builder
	for _, l := range strings.Split(strings.TrimRight(s, "\n"), "\n") {
		b.WriteString("         | " + l + "\n")
	}
	return b.String()
}
