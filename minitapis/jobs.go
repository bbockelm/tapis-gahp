package minitapis

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Job status values (JobStatusType).
const (
	StatusPending          = "PENDING"
	StatusProcessingInputs = "PROCESSING_INPUTS"
	StatusStagingInputs    = "STAGING_INPUTS"
	StatusStagingJob       = "STAGING_JOB"
	StatusSubmittingJob    = "SUBMITTING_JOB"
	StatusQueued           = "QUEUED"
	StatusRunning          = "RUNNING"
	StatusArchiving        = "ARCHIVING"
	StatusBlocked          = "BLOCKED"
	StatusPaused           = "PAUSED"
	StatusFinished         = "FINISHED"
	StatusCancelled        = "CANCELLED"
	StatusFailed           = "FAILED"
)

func isTerminal(status string) bool {
	return status == StatusFinished || status == StatusCancelled || status == StatusFailed
}

const (
	tapisEnvPrefix   = "_tapis"
	tapisEnvUnset    = "!tapis_not_set"
	defaultTapisQ    = "tapis.jobq.submit.DefaultQueue"
	jobCreateMessage = "Job created"
)

// Job mirrors edu.utexas.tacc.tapis.jobs.model.Job as Gson serializes it:
// declared field order, nulls included, and fileInputs, parameterSet and
// subscriptions as JSON-encoded strings.
type Job struct {
	ID                     int             `json:"id"`
	Name                   string          `json:"name"`
	Owner                  string          `json:"owner"`
	Tenant                 string          `json:"tenant"`
	Description            string          `json:"description"`
	Status                 string          `json:"status"`
	Condition              *string         `json:"condition"`
	LastMessage            string          `json:"lastMessage"`
	Created                jtime           `json:"created"`
	Ended                  *jtime          `json:"ended"`
	LastUpdated            jtime           `json:"lastUpdated"`
	UUID                   string          `json:"uuid"`
	AppID                  string          `json:"appId"`
	AppVersion             string          `json:"appVersion"`
	ArchiveOnAppError      bool            `json:"archiveOnAppError"`
	ArchiveMode            string          `json:"archiveMode"`
	DynamicExecSystem      bool            `json:"dynamicExecSystem"`
	ExecSystemID           string          `json:"execSystemId"`
	ExecSystemExecDir      string          `json:"execSystemExecDir"`
	ExecSystemInputDir     string          `json:"execSystemInputDir"`
	ExecSystemOutputDir    string          `json:"execSystemOutputDir"`
	ExecSystemLogicalQueue *string         `json:"execSystemLogicalQueue"`
	ArchiveSystemID        string          `json:"archiveSystemId"`
	ArchiveSystemDir       string          `json:"archiveSystemDir"`
	DtnSystemID            *string         `json:"dtnSystemId"`
	DtnSystemInputDir      *string         `json:"dtnSystemInputDir"`
	DtnSystemOutputDir     *string         `json:"dtnSystemOutputDir"`
	NodeCount              int             `json:"nodeCount"`
	CoresPerNode           int             `json:"coresPerNode"`
	MemoryMB               int             `json:"memoryMB"`
	MaxMinutes             int             `json:"maxMinutes"`
	FileInputs             string          `json:"fileInputs"`
	ParameterSet           string          `json:"parameterSet"`
	ExecSystemConstraints  *string         `json:"execSystemConstraints"`
	Subscriptions          string          `json:"subscriptions"`
	BlockedCount           int             `json:"blockedCount"`
	RemoteJobID            *string         `json:"remoteJobId"`
	RemoteJobID2           *string         `json:"remoteJobId2"`
	RemoteOutcome          *string         `json:"remoteOutcome"`
	RemoteResultInfo       *string         `json:"remoteResultInfo"`
	RemoteQueue            *string         `json:"remoteQueue"`
	RemoteSubmitted        *jtime          `json:"remoteSubmitted"`
	RemoteStarted          *jtime          `json:"remoteStarted"`
	RemoteEnded            *jtime          `json:"remoteEnded"`
	RemoteSubmitRetries    int             `json:"remoteSubmitRetries"`
	RemoteChecksSuccess    int             `json:"remoteChecksSuccess"`
	RemoteChecksFailed     int             `json:"remoteChecksFailed"`
	RemoteLastStatusCheck  *jtime          `json:"remoteLastStatusCheck"`
	InputTransactionID     *string         `json:"inputTransactionId"`
	InputCorrelationID     *string         `json:"inputCorrelationId"`
	ArchiveTransactionID   *string         `json:"archiveTransactionId"`
	ArchiveCorrelationID   *string         `json:"archiveCorrelationId"`
	StageAppTransactionID  *string         `json:"stageAppTransactionId"`
	StageAppCorrelationID  *string         `json:"stageAppCorrelationId"`
	DtnInputTransactionID  *string         `json:"dtnInputTransactionId"`
	DtnInputCorrelationID  *string         `json:"dtnInputCorrelationId"`
	DtnOutputTransactionID *string         `json:"dtnOutputTransactionId"`
	DtnOutputCorrelationID *string         `json:"dtnOutputCorrelationId"`
	TapisQueue             string          `json:"tapisQueue"`
	Visible                bool            `json:"visible"`
	Createdby              string          `json:"createdby"`
	CreatedbyTenant        string          `json:"createdbyTenant"`
	Tags                   []string        `json:"tags"`
	JobType                string          `json:"jobType"`
	IsMpi                  bool            `json:"isMpi"`
	MpiCmd                 *string         `json:"mpiCmd"`
	CmdPrefix              *string         `json:"cmdPrefix"`
	SharedAppCtx           string          `json:"sharedAppCtx"`
	SharedAppCtxAttribs    []string        `json:"sharedAppCtxAttribs"`
	TrackingID             *string         `json:"trackingId"`
	Notes                  json.RawMessage `json:"notes"`
	// Non-transient cache fields in Job.java; Gson emits them (null when the
	// job was loaded from the database, as on every GET).
	FileInputsSpec    any `json:"_fileInputsSpec"`
	ParameterSetModel any `json:"_parameterSetModel"`
}

// ---------------------------------------------------------------------------
// Request model (ReqSubmitJob). Unknown fields are rejected, matching the
// "additionalProperties": false JSON schema the Jobs service validates with.
// ---------------------------------------------------------------------------

type reqArgSpec struct {
	Name        *string         `json:"name"`
	Description *string         `json:"description"`
	Include     *bool           `json:"include"`
	Arg         *string         `json:"arg"`
	Notes       json.RawMessage `json:"notes"`
}

type reqKV struct {
	Key         *string         `json:"key"`
	Value       *string         `json:"value"`
	Description *string         `json:"description"`
	Include     *bool           `json:"include"`
	Notes       json.RawMessage `json:"notes"`
}

type reqParameterSet struct {
	AppArgs          []reqArgSpec   `json:"appArgs"`
	ContainerArgs    []reqArgSpec   `json:"containerArgs"`
	SchedulerOptions []reqArgSpec   `json:"schedulerOptions"`
	EnvVariables     []reqKV        `json:"envVariables"`
	ArchiveFilter    *ArchiveFilter `json:"archiveFilter"`
	LogConfig        *LogConfig     `json:"logConfig"`
}

type reqFileInput struct {
	Name           *string         `json:"name"`
	Description    *string         `json:"description"`
	EnvKey         *string         `json:"envKey"`
	AutoMountLocal *bool           `json:"autoMountLocal"`
	SourceURL      *string         `json:"sourceUrl"`
	TargetPath     *string         `json:"targetPath"`
	Notes          json.RawMessage `json:"notes"`
}

type reqFileInputArray struct {
	Name        *string         `json:"name"`
	Description *string         `json:"description"`
	EnvKey      *string         `json:"envKey"`
	SourceURLs  []string        `json:"sourceUrls"`
	TargetDir   *string         `json:"targetDir"`
	Notes       json.RawMessage `json:"notes"`
}

type reqSubmitJob struct {
	Name                   *string             `json:"name"`
	Owner                  *string             `json:"owner"`
	Tenant                 *string             `json:"tenant"`
	Description            *string             `json:"description"`
	AppID                  *string             `json:"appId"`
	AppVersion             *string             `json:"appVersion"`
	JobType                *string             `json:"jobType"`
	ArchiveOnAppError      *bool               `json:"archiveOnAppError"`
	ArchiveMode            *string             `json:"archiveMode"`
	DynamicExecSystem      *bool               `json:"dynamicExecSystem"`
	ExecSystemConstraints  []string            `json:"execSystemConstraints"`
	ExecSystemID           *string             `json:"execSystemId"`
	ExecSystemExecDir      *string             `json:"execSystemExecDir"`
	ExecSystemInputDir     *string             `json:"execSystemInputDir"`
	ExecSystemOutputDir    *string             `json:"execSystemOutputDir"`
	ExecSystemLogicalQueue *string             `json:"execSystemLogicalQueue"`
	ArchiveSystemID        *string             `json:"archiveSystemId"`
	ArchiveSystemDir       *string             `json:"archiveSystemDir"`
	DtnSystemInputDir      *string             `json:"dtnSystemInputDir"`
	DtnSystemOutputDir     *string             `json:"dtnSystemOutputDir"`
	NodeCount              *int                `json:"nodeCount"`
	CoresPerNode           *int                `json:"coresPerNode"`
	MemoryMB               *int                `json:"memoryMB"`
	MaxMinutes             *int                `json:"maxMinutes"`
	FileInputs             []reqFileInput      `json:"fileInputs"`
	FileInputArrays        []reqFileInputArray `json:"fileInputArrays"`
	ParameterSet           *reqParameterSet    `json:"parameterSet"`
	Tags                   []string            `json:"tags"`
	Subscriptions          []json.RawMessage   `json:"subscriptions"`
	IsMpi                  *bool               `json:"isMpi"`
	MpiCmd                 *string             `json:"mpiCmd"`
	CmdPrefix              *string             `json:"cmdPrefix"`
	Notes                  json.RawMessage     `json:"notes"`
}

// ---------------------------------------------------------------------------
// Resolved (stored) model: what ends up JSON-encoded in Job.parameterSet and
// Job.fileInputs.
// ---------------------------------------------------------------------------

type jobArgSpec struct {
	Name        *string `json:"name"`
	Description *string `json:"description"`
	Include     *bool   `json:"include"`
	Arg         string  `json:"arg"`
	Notes       *string `json:"notes"`

	inputMode string // app inputMode, "" for request-only args
}

type jobKV struct {
	Key         string  `json:"key"`
	Value       string  `json:"value"`
	Description *string `json:"description"`
	Include     *bool   `json:"include"`
	Notes       *string `json:"notes"`
}

type jobArchiveFilter struct {
	Includes           []string `json:"includes"`
	Excludes           []string `json:"excludes"`
	IncludeLaunchFiles bool     `json:"includeLaunchFiles"`
}

type jobParameterSet struct {
	AppArgs          []*jobArgSpec     `json:"appArgs"`
	ContainerArgs    []*jobArgSpec     `json:"containerArgs"`
	SchedulerOptions []*jobArgSpec     `json:"schedulerOptions"`
	EnvVariables     []*jobKV          `json:"envVariables"`
	ArchiveFilter    *jobArchiveFilter `json:"archiveFilter"`
	LogConfig        *LogConfig        `json:"logConfig"`
}

type jobFileInput struct {
	Name             *string `json:"name"`
	Description      *string `json:"description"`
	EnvKey           *string `json:"envKey"`
	AutoMountLocal   *bool   `json:"autoMountLocal"`
	SourceURL        string  `json:"sourceUrl"`
	TargetPath       string  `json:"targetPath"`
	Notes            *string `json:"notes"`
	Optional         bool    `json:"optional"`
	SrcSharedAppCtx  string  `json:"srcSharedAppCtx"`
	DestSharedAppCtx string  `json:"destSharedAppCtx"`
}

type historyEvent struct {
	Event            string  `json:"event"`
	Created          jtime   `json:"created"`
	EventDetail      string  `json:"eventDetail"`
	Description      string  `json:"description"`
	TransferTaskUUID *string `json:"transferTaskUuid"`
	TransferSummary  any     `json:"transferSummary"`
}

// jobState is the server-side record of a job. Fields other than job and
// history are immutable after submit; job/history are guarded by Server.mu.
type jobState struct {
	job     Job
	history []historyEvent

	app       *App
	execSys   *System
	archSys   *System
	params    *jobParameterSet
	inputs    []*jobFileInput
	runtime   string
	scheduler string

	cancelOnce sync.Once
	cancelCh   chan struct{}
	blockCh    chan time.Duration
}

// ---------------------------------------------------------------------------
// Submission
// ---------------------------------------------------------------------------

func strOr(p *string, def string) string {
	if p == nil || strings.TrimSpace(*p) == "" {
		return def
	}
	return *p
}

func isBlank(p *string) bool { return p == nil || strings.TrimSpace(*p) == "" }

var dangerousChars = regexp.MustCompile("[&><|;`]")

func hasControlChars(s string) (int, bool) {
	for i, r := range s {
		if r < 0x20 || (r >= 0x7f && r <= 0x9f) {
			return i, true
		}
	}
	return 0, false
}

func detectControlChars(object, field, value string) error {
	if i, bad := hasControlChars(value); bad {
		sanitized := strings.Map(func(r rune) rune {
			if r < 0x20 || (r >= 0x7f && r <= 0x9f) {
				return '?'
			}
			return r
		}, value)
		return badRequest("JOBS_INVALID_CHAR_DETECTED The %s[%s] input value (%s) contains a prohibited character such as an unprintable control character: TAPIS_INVALID_INPUT_CHARACTER Invalid character at index %d.",
			object, field, sanitized, i)
	}
	return nil
}

func hasDangerous(object, field, value string) error {
	if value == "" {
		return nil
	}
	if _, bad := hasControlChars(value); bad || dangerousChars.MatchString(value) {
		return badRequest("JOBS_INVALID_INPUT_CHARACTERS The %s[%s] input value (%s) contains a prohibited character such as a control character or one of [&, >, <, |, ;, `]",
			object, field, value)
	}
	return nil
}

// notesString is JobsApiUtils.convertInputObjectToString.
func notesString(raw json.RawMessage) (*string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		s := "{}"
		return &s, nil
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, badRequest("TAPIS_JSON_PARSE_ERROR notes must be a JSON object: %v", err)
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		return nil, err
	}
	s := buf.String()
	return &s, nil
}

// SubmitJobJSON submits a job as user from a ReqSubmitJob document and
// returns its UUID (test helper; the HTTP path is POST /v3/jobs/submit).
func (s *Server) SubmitJobJSON(user string, raw []byte) (string, error) {
	req, err := decodeSubmit(raw)
	if err != nil {
		return "", err
	}
	js, err := s.newJob(user, req)
	if err != nil {
		return "", err
	}
	s.startJob(js)
	return js.job.UUID, nil
}

func decodeSubmit(raw []byte) (*reqSubmitJob, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var req reqSubmitJob
	if err := dec.Decode(&req); err != nil {
		return nil, badRequest("TAPIS_JSON_VALIDATION_ERROR JSON validation error: %v", err)
	}
	var missing []string
	if isBlank(req.Name) {
		missing = append(missing, "name")
	}
	if isBlank(req.AppID) {
		missing = append(missing, "appId")
	}
	if isBlank(req.AppVersion) {
		missing = append(missing, "appVersion")
	}
	if len(missing) > 0 {
		return nil, badRequest("TAPIS_JSON_VALIDATION_ERROR JSON validation error: #: required key [%s] not found", strings.Join(missing, ", "))
	}
	if ps := req.ParameterSet; ps != nil {
		for _, list := range [][]reqArgSpec{ps.AppArgs, ps.ContainerArgs, ps.SchedulerOptions} {
			for _, a := range list {
				if isBlank(a.Arg) {
					return nil, badRequest("TAPIS_JSON_VALIDATION_ERROR JSON validation error: #/parameterSet: required key [arg] not found")
				}
			}
		}
		for _, kv := range ps.EnvVariables {
			if kv.Key == nil || kv.Value == nil {
				return nil, badRequest("TAPIS_JSON_VALIDATION_ERROR JSON validation error: #/parameterSet/envVariables: required keys [key, value] not found")
			}
		}
		if lc := ps.LogConfig; lc != nil && (lc.StdoutFilename == "" || lc.StderrFilename == "") {
			return nil, badRequest("TAPIS_JSON_VALIDATION_ERROR JSON validation error: #/parameterSet/logConfig: required key [stdoutFilename, stderrFilename] not found")
		}
	}
	if req.ArchiveMode != nil {
		switch *req.ArchiveMode {
		case "ALWAYS", "SKIP_ON_FAIL", "NEVER":
		default:
			return nil, badRequest("TAPIS_JSON_VALIDATION_ERROR JSON validation error: #/archiveMode: %s is not a valid enum value", *req.ArchiveMode)
		}
	}
	return &req, nil
}

// newJob is SubmitContext.initNewJob: merge request, app and system values,
// resolve macros and canonicalize paths.
func (s *Server) newJob(user string, req *reqSubmitJob) (*jobState, error) {
	tenant := s.cfg.TenantID
	if !isBlank(req.Tenant) && *req.Tenant != tenant {
		return nil, &apiError{http.StatusForbidden, fmt.Sprintf("JOBS_INVALID_TENANT Tenant %s is not served by this mock.", *req.Tenant)}
	}
	owner := user
	if !isBlank(req.Owner) && *req.Owner != user {
		return nil, &apiError{http.StatusForbidden, fmt.Sprintf("JOBS_INVALID_OWNER User %s may not submit jobs on behalf of %s.", user, *req.Owner)}
	}
	appID, appVersion := *req.AppID, *req.AppVersion
	app, ok := s.lookupApp(appID, appVersion)
	if !ok {
		return nil, &apiError{http.StatusNotFound, fmt.Sprintf("TAPIS_APPCLIENT_NOT_FOUND Application %s v%s not found for user %s@%s.", appID, appVersion, owner, tenant)}
	}
	uuid := newUUID() + "-007"
	if !app.Enabled || !app.VersionEnabled {
		return nil, badRequest("JOBS_APP_NOT_AVAILABLE Job %s detected that application %s version %s is unavailable.", uuid, app.ID, app.Version)
	}
	ja := app.JobAttributes
	created := time.Now().UTC().Truncate(time.Microsecond)

	// ---- systems
	if req.DynamicExecSystem == nil {
		req.DynamicExecSystem = ja.DynamicExecSystem
	}
	if req.DynamicExecSystem != nil && *req.DynamicExecSystem {
		return nil, badRequest("MINITAPIS_UNSUPPORTED dynamicExecSystem is not implemented by minitapis.")
	}
	if isBlank(req.ExecSystemID) {
		req.ExecSystemID = ja.ExecSystemID
	}
	if isBlank(req.ExecSystemID) {
		return nil, badRequest("JOBS_NO_EXEC_SYSTEM_SPECIFIED An execution system must be specified in the application definition or the job submission request unless dynamic system resolution is enabled.")
	}
	execSys, ok := s.lookupSystem(*req.ExecSystemID)
	if !ok {
		return nil, &apiError{http.StatusNotFound, fmt.Sprintf("TAPIS_SYSCLIENT_NOT_FOUND execution system %s not found for user %s@%s.", *req.ExecSystemID, owner, tenant)}
	}
	if !execSys.Enabled {
		return nil, badRequest("JOBS_SYSTEM_NOT_AVAILABLE Job %s detected that system %s is unavailable.", uuid, execSys.ID)
	}
	if !execSys.CanExec {
		return nil, badRequest("JOBS_INVALID_EXEC_SYSTEM System %s is not defined as an executable system.", execSys.ID)
	}
	if !execSys.EnableCmdPrefix && (!isBlank(req.CmdPrefix) || !isBlank(ja.CmdPrefix)) {
		return nil, badRequest("JOBS_CMD_PREFIX_NOT_ENABLED_FOR_SYSTEM System %s does not allow cmdPrefix.", execSys.ID)
	}
	if isBlank(execSys.JobWorkingDir) {
		return nil, badRequest("JOBS_EXEC_SYSTEM_NO_WORKING_DIR System %s does not define a jobWorkingDir.", execSys.ID)
	}
	if hasParentTraversal(*execSys.JobWorkingDir) {
		return nil, badRequest("TAPIS_PROHIBITED_DIR_PATTERN jobWorkingDir value cannot contain traversal pattern \"..\": %s", *execSys.JobWorkingDir)
	}
	if len(execSys.JobRuntimes) == 0 {
		return nil, badRequest("JOBS_EXEC_SYSTEM_NO_RUNTIME System %s does not define any job runtimes.", execSys.ID)
	}
	if isBlank(req.ArchiveSystemID) {
		req.ArchiveSystemID = ja.ArchiveSystemID
	}
	if isBlank(req.ArchiveSystemID) {
		req.ArchiveSystemID = req.ExecSystemID
	} else if err := hasDangerous("", "archiveSystemId", *req.ArchiveSystemID); err != nil {
		return nil, err
	}
	archSys := execSys
	if *req.ArchiveSystemID != execSys.ID {
		archSys, ok = s.lookupSystem(*req.ArchiveSystemID)
		if !ok {
			return nil, &apiError{http.StatusNotFound, fmt.Sprintf("TAPIS_SYSCLIENT_NOT_FOUND archive system %s not found for user %s@%s.", *req.ArchiveSystemID, owner, tenant)}
		}
	}

	// ---- job type: request, app, then system canRunBatch
	if isBlank(req.JobType) && app.JobType != "" {
		req.JobType = strPtr(app.JobType)
	}
	if isBlank(req.JobType) {
		if execSys.CanRunBatch {
			req.JobType = strPtr("BATCH")
		} else {
			req.JobType = strPtr("FORK")
		}
	}
	jobType := strings.ToUpper(*req.JobType)
	if jobType != "BATCH" && jobType != "FORK" {
		return nil, badRequest("JOBS_INVALID_JOBTYPE Invalid job type: %s.", *req.JobType)
	}

	// ---- logical queue (batch only)
	var hpcQueue *string
	if jobType == "BATCH" {
		if isBlank(req.ExecSystemLogicalQueue) {
			req.ExecSystemLogicalQueue = ja.ExecSystemLogicalQueue
		}
		if isBlank(req.ExecSystemLogicalQueue) {
			req.ExecSystemLogicalQueue = execSys.BatchDefaultLogicalQueue
		}
		if isBlank(req.ExecSystemLogicalQueue) {
			return nil, badRequest("JOBS_NO_LOGICAL_QUEUE No Tapis queue was specified for system %s when running application %s in tenant %s. ", execSys.ID, app.ID, tenant)
		}
		var names []string
		for _, q := range execSys.BatchLogicalQueues {
			names = append(names, q.Name)
			if q.Name == *req.ExecSystemLogicalQueue {
				hpcQueue = strPtr(q.HpcQueueName)
			}
		}
		if hpcQueue == nil {
			return nil, badRequest("JOBS_INVALID_LOGICAL_QUEUE The Tapis queue \"%s\" specified on system %s for application %s in tenant %s is not valid.  Valid queues are [%s].",
				*req.ExecSystemLogicalQueue, execSys.ID, app.ID, tenant, strings.Join(names, ", "))
		}
	}

	// ---- parameter set
	params, err := s.resolveParameterSet(req, app, execSys)
	if err != nil {
		return nil, err
	}

	// ---- directories (unresolved; macros are expanded below)
	pick := func(reqv, appv *string, def string) string {
		if !isBlank(reqv) {
			return *reqv
		}
		if !isBlank(appv) {
			return *appv
		}
		return def
	}
	const defInputDir = "/${JobWorkingDir}/jobs/${JobUUID}"
	inputDir := pick(req.ExecSystemInputDir, ja.ExecSystemInputDir, defInputDir)
	execDir := pick(req.ExecSystemExecDir, ja.ExecSystemExecDir, defInputDir)
	outputDir := pick(req.ExecSystemOutputDir, ja.ExecSystemOutputDir, defInputDir+"/output")
	archiveDir := pick(req.ArchiveSystemDir, ja.ArchiveSystemDir, "")
	if archiveDir == "" {
		if archSys == execSys {
			// Leave the output in place when the exec system is also the archive system.
			archiveDir = outputDir
		} else {
			archiveDir = "/jobs/${JobUUID}/archive"
		}
	}
	for _, d := range []struct{ name, v string }{{"ExecSystemInputDir", inputDir}, {"ExecSystemExecDir", execDir},
		{"ExecSystemOutputDir", outputDir}, {"ArchiveSystemDir", archiveDir}} {
		if err := sanitizeDir(d.name, d.v); err != nil {
			return nil, err
		}
	}

	// ---- archive mode & flags
	archiveMode := "ALWAYS"
	if req.ArchiveMode != nil {
		archiveMode = *req.ArchiveMode
	} else if ja.ArchiveMode != nil {
		archiveMode = *ja.ArchiveMode
	}
	description := strOr(req.Description, strOr(ja.Description, fmt.Sprintf("%s-%s submitted by %s@%s", app.ID, app.Version, owner, tenant)))
	archiveOnAppError := true
	if req.ArchiveOnAppError != nil {
		archiveOnAppError = *req.ArchiveOnAppError
	} else if ja.ArchiveOnAppError != nil {
		archiveOnAppError = *ja.ArchiveOnAppError
	}
	limit := func(reqv, appv *int, def int) int {
		v := reqv
		if v == nil {
			v = appv
		}
		if v == nil || *v <= 0 {
			return def
		}
		return *v
	}
	nodeCount := limit(req.NodeCount, ja.NodeCount, 1)
	coresPerNode := limit(req.CoresPerNode, ja.CoresPerNode, 1)
	memoryMB := limit(req.MemoryMB, ja.MemoryMB, 100)
	maxMinutes := limit(req.MaxMinutes, ja.MaxMinutes, 10)
	if jobType == "BATCH" {
		for _, q := range execSys.BatchLogicalQueues {
			if q.Name != *req.ExecSystemLogicalQueue {
				continue
			}
			if q.MaxMinutes > 0 && maxMinutes > q.MaxMinutes {
				return nil, badRequest("JOBS_Q_EXCEEDED_MAX_MINUTES The job requested %d minutes but the maximum allowed for queue %s is %d.", maxMinutes, q.Name, q.MaxMinutes)
			}
			if q.MaxNodeCount > 0 && nodeCount > q.MaxNodeCount {
				return nil, badRequest("JOBS_Q_EXCEEDED_MAX_NODES The job requested %d nodes but the maximum allowed for queue %s is %d.", nodeCount, q.Name, q.MaxNodeCount)
			}
		}
	}

	// ---- tags, subscriptions, notes
	tagSet := map[string]bool{}
	for _, t := range append(append([]string{}, req.Tags...), ja.Tags...) {
		tagSet[t] = true
	}
	tags := sortedKeys(tagSet)
	subs := append([]json.RawMessage{}, req.Subscriptions...)
	subs = append(subs, ja.Subscriptions...)
	subsJSON, _ := json.Marshal(subs)
	notes := json.RawMessage("{}")
	if len(req.Notes) > 0 && string(req.Notes) != "null" {
		var obj map[string]any
		if err := json.Unmarshal(req.Notes, &obj); err != nil {
			return nil, badRequest("JOBS_INVALID_NOTES The notes field must be a JSON object: %v", err)
		}
		if len(req.Notes) > 65536 {
			return nil, badRequest("JOBS_NOTES_TOO_LONG The notes field exceeds 65536 bytes.")
		}
		var buf bytes.Buffer
		_ = json.Compact(&buf, req.Notes)
		notes = buf.Bytes()
	}

	// ---- file inputs
	inputs, err := resolveFileInputs(req, app)
	if err != nil {
		return nil, err
	}
	envNames := map[string]bool{}
	for _, kv := range params.EnvVariables {
		envNames[kv.Key] = true
	}
	for _, in := range inputs {
		if in.EnvKey == nil {
			continue
		}
		name := strOr(in.Name, "unnamed")
		if envNames[*in.EnvKey] {
			return nil, badRequest("JOBS_DUPLICATE_ENV_VAR Duplicate environment variable %s from EnvKey from \"%s\" input file.", *in.EnvKey, name)
		}
		envNames[*in.EnvKey] = true
		t := true
		e := "{}"
		params.EnvVariables = append(params.EnvVariables, &jobKV{Key: *in.EnvKey, Value: in.TargetPath,
			Description: strPtr("EnvKey from input file: " + name), Include: &t, Notes: &e})
	}

	// ---- macros (SubmitContext.assignMacros)
	macros := map[string]string{
		mJobUUID:            uuid,
		mTenant:             tenant,
		mJobOwner:           owner,
		mEffectiveUserID:    effectiveUser(execSys, owner),
		mAppID:              app.ID,
		mAppVersion:         app.Version,
		mExecSystemID:       execSys.ID,
		mArchiveSystemID:    archSys.ID,
		mDynamicExecSystem:  "false",
		mArchiveOnAppError:  strconv.FormatBool(archiveOnAppError),
		mArchiveMode:        archiveMode,
		mSysRootDir:         execSys.RootDir,
		mSysHost:            execSys.Host,
		mNodes:              strconv.Itoa(nodeCount),
		mCoresPerNode:       strconv.Itoa(coresPerNode),
		mMemoryMB:           strconv.Itoa(memoryMB),
		mMaxMinutes:         strconv.Itoa(maxMinutes),
		mJobCreateTimestamp: formatInstant(created),
		mJobCreateDate:      created.Format("2006-01-02") + "Z",
		mJobCreateTime:      isoOffsetTime(created),
	}
	if execSys.BatchScheduler != nil {
		macros[mSysBatchScheduler] = *execSys.BatchScheduler
	}
	if !isBlank(req.ExecSystemLogicalQueue) {
		macros[mExecSystemLogicalQueue] = *req.ExecSystemLogicalQueue
		for _, q := range execSys.BatchLogicalQueues {
			if q.Name == *req.ExecSystemLogicalQueue {
				macros[mExecSystemHPCQueue] = q.HpcQueueName
			}
		}
	}
	name := replaceMacros(*req.Name, macros)
	if err := detectControlChars("", "jobName", name); err != nil {
		return nil, err
	}
	macros[mJobName] = name

	// Derived macros: assign the ones that need no resolution first.
	wd := *execSys.JobWorkingDir
	type derived struct {
		macro string
		val   *string
	}
	stdout, stderr := params.LogConfig.StdoutFilename, params.LogConfig.StderrFilename
	ds := []derived{{mJobWorkingDir, &wd}, {mExecSystemInputDir, &inputDir}, {mExecSystemExecDir, &execDir},
		{mExecSystemOutputDir, &outputDir}, {mArchiveSystemDir, &archiveDir},
		{mStdoutFilename, &stdout}, {mStderrFilename, &stderr}}
	for _, d := range ds {
		if !needsResolution(*d.val) {
			macros[d.macro] = *d.val
		}
	}
	for _, d := range ds {
		if _, done := macros[d.macro]; done {
			continue
		}
		v, err := s.resolveMacros(*d.val, macros)
		if err != nil {
			return nil, badRequest("%s", err.Error())
		}
		*d.val = v
		macros[d.macro] = v
	}
	params.LogConfig.StdoutFilename, params.LogConfig.StderrFilename = stdout, stderr

	// resolveParameterSetMacros: simple substitution in args, filters, logConfig.
	for _, group := range []struct {
		name string
		list []*jobArgSpec
	}{{"schedulerOptions", params.SchedulerOptions}, {"appArgs", params.AppArgs}, {"containerArgs", params.ContainerArgs}} {
		for _, a := range group.list {
			a.Arg = replaceMacros(a.Arg, macros)
			if err := detectControlChars(group.name, strOr(a.Name, "unnamed"), a.Arg); err != nil {
				return nil, err
			}
		}
	}
	for i, v := range params.ArchiveFilter.Includes {
		params.ArchiveFilter.Includes[i] = replaceMacros(v, macros)
	}
	for i, v := range params.ArchiveFilter.Excludes {
		params.ArchiveFilter.Excludes[i] = replaceMacros(v, macros)
	}
	params.LogConfig.StdoutFilename = replaceMacros(params.LogConfig.StdoutFilename, macros)
	params.LogConfig.StderrFilename = replaceMacros(params.LogConfig.StderrFilename, macros)
	for _, f := range []string{params.LogConfig.StdoutFilename, params.LogConfig.StderrFilename} {
		if hasParentTraversal(f) || strings.HasPrefix(f, "/") {
			return nil, badRequest("JOBS_INVALID_LOG_CONFIG Log file names must be relative to the output directory and may not contain \"..\": %s", f)
		}
	}

	// finalizePaths: sanitize, canonicalize, refresh path macros.
	for _, d := range []struct{ name, v string }{{"JobWorkingDir", macros[mJobWorkingDir]}, {"ExecSystemInputDir", inputDir},
		{"ExecSystemExecDir", execDir}, {"ExecSystemOutputDir", outputDir}, {"ArchiveSystemDir", archiveDir}} {
		if err := sanitizeDir(d.name, d.v); err != nil {
			return nil, err
		}
	}
	macros[mJobWorkingDir] = enforceSlashPolicy(macros[mJobWorkingDir])
	inputDir, execDir = enforceSlashPolicy(inputDir), enforceSlashPolicy(execDir)
	outputDir, archiveDir = enforceSlashPolicy(outputDir), enforceSlashPolicy(archiveDir)
	macros[mExecSystemInputDir], macros[mExecSystemExecDir] = inputDir, execDir
	macros[mExecSystemOutputDir], macros[mArchiveSystemDir] = outputDir, archiveDir

	// populateJob: macros become _tapis env vars; list sorted case-insensitively.
	for k, v := range macros {
		params.EnvVariables = append(params.EnvVariables, &jobKV{Key: tapisEnvPrefix + k, Value: v})
	}
	sort.SliceStable(params.EnvVariables, func(i, j int) bool {
		return strings.ToLower(params.EnvVariables[i].Key) < strings.ToLower(params.EnvVariables[j].Key)
	})
	psJSON, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	fiJSON, _ := json.Marshal(inputs)

	ts := jtime(created)
	job := Job{
		Name:                name,
		Owner:               owner,
		Tenant:              tenant,
		Description:         replaceMacros(description, macros),
		Status:              StatusPending,
		LastMessage:         jobCreateMessage,
		Created:             ts,
		LastUpdated:         ts,
		UUID:                uuid,
		AppID:               app.ID,
		AppVersion:          app.Version,
		ArchiveOnAppError:   archiveOnAppError,
		ArchiveMode:         archiveMode,
		ExecSystemID:        execSys.ID,
		ExecSystemExecDir:   execDir,
		ExecSystemInputDir:  inputDir,
		ExecSystemOutputDir: outputDir,
		ArchiveSystemID:     archSys.ID,
		ArchiveSystemDir:    archiveDir,
		NodeCount:           nodeCount,
		CoresPerNode:        coresPerNode,
		MemoryMB:            memoryMB,
		MaxMinutes:          maxMinutes,
		FileInputs:          string(fiJSON),
		ParameterSet:        string(psJSON),
		Subscriptions:       string(subsJSON),
		TapisQueue:          defaultTapisQ,
		Visible:             true,
		Createdby:           user,
		CreatedbyTenant:     tenant,
		Tags:                tags,
		JobType:             jobType,
		IsMpi:               (req.IsMpi != nil && *req.IsMpi) || (req.IsMpi == nil && ja.IsMpi != nil && *ja.IsMpi),
		MpiCmd:              firstNonBlank(req.MpiCmd, ja.MpiCmd),
		CmdPrefix:           firstNonBlank(req.CmdPrefix, ja.CmdPrefix),
		SharedAppCtx:        "",
		Notes:               notes,
		RemoteQueue:         hpcQueue,
	}
	if jobType == "BATCH" {
		job.ExecSystemLogicalQueue = req.ExecSystemLogicalQueue
	}
	if len(req.ExecSystemConstraints) > 0 {
		c := strings.Join(req.ExecSystemConstraints, " AND ")
		job.ExecSystemConstraints = &c
	}
	sched := ""
	if execSys.BatchScheduler != nil {
		sched = *execSys.BatchScheduler
	}
	js := &jobState{
		job:       job,
		app:       app,
		execSys:   execSys,
		archSys:   archSys,
		params:    params,
		inputs:    inputs,
		runtime:   app.Runtime,
		scheduler: sched,
		cancelCh:  make(chan struct{}),
		blockCh:   make(chan time.Duration, 4),
	}
	s.mu.Lock()
	s.nextJobID++
	js.job.ID = s.nextJobID
	s.jobs[uuid] = js
	s.jobOrder = append(s.jobOrder, js)
	s.recordEventLocked(js, StatusPending, "")
	s.mu.Unlock()
	s.log.Info("job submitted", "uuid", uuid, "app", app.ID, "version", app.Version, "jobType", jobType,
		"execSystem", execSys.ID, "user", user)
	return js, nil
}

func firstNonBlank(ps ...*string) *string {
	for _, p := range ps {
		if !isBlank(p) {
			return p
		}
	}
	return nil
}

func effectiveUser(sys *System, owner string) string {
	if sys.EffectiveUserID == "${apiUserId}" {
		return owner
	}
	return sys.EffectiveUserID
}

func sanitizeDir(name, v string) error {
	if hasParentTraversal(v) {
		return badRequest("TAPIS_PROHIBITED_DIR_PATTERN %s value cannot contain traversal pattern \"..\": %s", name, v)
	}
	return detectControlChars("", name, v)
}

// enforceSlashPolicy collapses repeated slashes, drops a trailing slash and
// ensures a leading slash (Path.of(s).toString() plus a "/" prefix).
func enforceSlashPolicy(p string) string {
	for strings.Contains(p, "//") {
		p = strings.ReplaceAll(p, "//", "/")
	}
	if len(p) > 1 {
		p = strings.TrimSuffix(p, "/")
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}

// isoOffsetTime is DateTimeFormatter.ISO_OFFSET_TIME for a UTC time.
func isoOffsetTime(t time.Time) string {
	s := t.Format("15:04:05")
	if ns := t.Nanosecond(); ns != 0 {
		frac := strings.TrimRight(fmt.Sprintf("%09d", ns), "0")
		s += "." + frac
	}
	return s + "Z"
}

// mergeArgs is JobParmSetMarshaller.mergeArgSpecList.
func mergeArgs(reqList []reqArgSpec, appList []AppArgSpec, argType string) ([]*jobArgSpec, error) {
	if len(reqList)+len(appList) == 0 {
		return []*jobArgSpec{}, nil
	}
	var scratch []*jobArgSpec
	rejected := map[string]bool{}
	reqInclude := func(name string, def bool) bool {
		for _, r := range reqList {
			if r.Name != nil && *r.Name == name {
				return r.Include == nil || *r.Include
			}
		}
		return def
	}
	seen := map[string]bool{}
	for _, a := range appList {
		if seen[a.Name] {
			return nil, badRequest("JOBS_DUPLICATE_ARG_NAME Duplicate app argument name: %s", a.Name)
		}
		seen[a.Name] = true
		mode := "INCLUDE_ON_DEMAND"
		if a.InputMode != nil && *a.InputMode != "" {
			mode = *a.InputMode
		}
		include := true
		switch mode {
		case "INCLUDE_BY_DEFAULT":
			include = reqInclude(a.Name, true)
		case "INCLUDE_ON_DEMAND":
			include = reqInclude(a.Name, false)
		}
		if !include {
			rejected[a.Name] = true
			continue
		}
		n := a.Name
		spec := &jobArgSpec{Name: &n, Description: a.Description, inputMode: mode}
		if a.Arg != nil {
			spec.Arg = *a.Arg
		}
		if len(a.Notes) > 0 && string(a.Notes) != "null" {
			s := string(a.Notes)
			spec.Notes = &s
		}
		scratch = append(scratch, spec)
	}
	reqSeen := map[string]bool{}
	for _, r := range reqList {
		arg := ""
		if r.Arg != nil {
			arg = *r.Arg
		}
		if isBlank(r.Name) {
			spec := &jobArgSpec{Description: r.Description, Include: r.Include, Arg: arg}
			if len(r.Notes) > 0 && string(r.Notes) != "null" {
				s := string(r.Notes)
				spec.Notes = &s
			}
			scratch = append(scratch, spec)
			continue
		}
		name := *r.Name
		if reqSeen[name] {
			return nil, badRequest("JOBS_DUPLICATE_ARG_NAME Duplicate request argument name: %s", name)
		}
		reqSeen[name] = true
		if rejected[name] {
			continue
		}
		var target *jobArgSpec
		for _, sp := range scratch {
			if sp.Name != nil && *sp.Name == name {
				target = sp
			}
		}
		if target == nil {
			n := name
			spec := &jobArgSpec{Name: &n, Description: r.Description, Include: r.Include, Arg: arg}
			if len(r.Notes) > 0 && string(r.Notes) != "null" {
				s := string(r.Notes)
				spec.Notes = &s
			}
			scratch = append(scratch, spec)
			continue
		}
		if target.inputMode == "FIXED" {
			return nil, badRequest("JOBS_FIXED_ARG_ERROR The %s argument %s is FIXED in the application and cannot be overridden.", argType, name)
		}
		target.Include = r.Include
		if arg != "" {
			target.Arg = arg
		}
		if len(r.Notes) > 0 && string(r.Notes) != "null" {
			s := string(r.Notes)
			target.Notes = &s
		}
		if !isBlank(r.Description) {
			if isBlank(target.Description) {
				target.Description = r.Description
			} else {
				d := *target.Description + "\n\n" + *r.Description
				target.Description = &d
			}
		}
	}
	out := []*jobArgSpec{}
	for _, sp := range scratch {
		if strings.TrimSpace(sp.Arg) == "" {
			if sp.inputMode == "INCLUDE_BY_DEFAULT" {
				continue
			}
			return nil, badRequest("JOBS_MISSING_ARG An argument named \"%s\" of type %s has no assigned value.", strOr(sp.Name, ""), argType)
		}
		name := strOr(sp.Name, "unnamed")
		if argType == "APP_ARGS" {
			if err := hasDangerous(argType, name, sp.Arg); err != nil {
				return nil, err
			}
		} else if f := strings.Fields(sp.Arg); len(f) > 0 {
			if err := hasDangerous(argType, f[0], f[0]); err != nil {
				return nil, err
			}
		}
		if sp.Notes != nil {
			if _, err := notesString(json.RawMessage(*sp.Notes)); err != nil {
				return nil, err
			}
		}
		out = append(out, sp)
	}
	return out, nil
}

// resolveParameterSet merges the request, app and system parameter sets.
func (s *Server) resolveParameterSet(req *reqSubmitJob, app *App, sys *System) (*jobParameterSet, error) {
	rps := req.ParameterSet
	if rps == nil {
		rps = &reqParameterSet{}
	}
	aps := app.JobAttributes.ParameterSet
	if aps == nil {
		aps = &AppParameterSet{}
	}
	ps := &jobParameterSet{}
	var err error
	if ps.AppArgs, err = mergeArgs(rps.AppArgs, aps.AppArgs, "APP_ARGS"); err != nil {
		return nil, err
	}
	if ps.ContainerArgs, err = mergeArgs(rps.ContainerArgs, aps.ContainerArgs, "CONTAINER_ARGS"); err != nil {
		return nil, err
	}
	if ps.SchedulerOptions, err = mergeArgs(rps.SchedulerOptions, aps.SchedulerOptions, "SCHEDULER_OPTIONS"); err != nil {
		return nil, err
	}
	if app.Runtime == "ZIP" {
		for _, a := range ps.ContainerArgs {
			if a.Arg != "--tapis-zip-save" {
				return nil, badRequest("JOBS_ZIP_CONTAINER_ARG_INVALID For runtime ZIP the only supported containerArg is --tapis-zip-save. Found: %s", a.Arg)
			}
		}
	}
	if ps.EnvVariables, err = mergeEnv(rps.EnvVariables, aps.EnvVariables, sys.JobEnvVariables); err != nil {
		return nil, err
	}

	// Archive filter: request lists plus app lists; includeLaunchFiles
	// request > app > true.
	af := &jobArchiveFilter{Includes: []string{}, Excludes: []string{}, IncludeLaunchFiles: true}
	var reqLaunch, appLaunch *bool
	if f := rps.ArchiveFilter; f != nil {
		af.Includes = append(af.Includes, f.Includes...)
		af.Excludes = append(af.Excludes, f.Excludes...)
		reqLaunch = f.IncludeLaunchFiles
	}
	if f := aps.ArchiveFilter; f != nil {
		af.Includes = append(af.Includes, f.Includes...)
		af.Excludes = append(af.Excludes, f.Excludes...)
		appLaunch = f.IncludeLaunchFiles
	}
	if reqLaunch != nil {
		af.IncludeLaunchFiles = *reqLaunch
	} else if appLaunch != nil {
		af.IncludeLaunchFiles = *appLaunch
	}
	for _, f := range append(append([]string{}, af.Includes...), af.Excludes...) {
		if strings.HasPrefix(f, "REGEX:") {
			if _, err := regexp.Compile(f[len("REGEX:"):]); err != nil {
				return nil, badRequest("JOBS_INVALID_ARCHIVE_FILTER Invalid regex filter %q: %v", f, err)
			}
		} else if _, err := globToRegexp(f); err != nil {
			return nil, badRequest("JOBS_INVALID_ARCHIVE_FILTER Invalid glob filter %q: %v", f, err)
		}
	}
	ps.ArchiveFilter = af

	// Log config: request > app > default (tapisjob.out for both).
	switch {
	case rps.LogConfig != nil:
		lc := *rps.LogConfig
		ps.LogConfig = &lc
	case aps.LogConfig != nil && aps.LogConfig.StdoutFilename != "":
		lc := *aps.LogConfig
		ps.LogConfig = &lc
	default:
		ps.LogConfig = &LogConfig{StdoutFilename: "tapisjob.out", StderrFilename: "tapisjob.out"}
	}
	return ps, nil
}

// mergeEnv is JobParmSetMarshaller.mergeEnvVariables.
func mergeEnv(reqList []reqKV, appList, sysList []KeyValuePair) ([]*jobKV, error) {
	out := []*jobKV{}
	reqKeys := map[string]int{}
	for i, r := range reqList {
		key := *r.Key
		if strings.HasPrefix(key, tapisEnvPrefix) || !envNamePattern.MatchString(key) {
			return nil, badRequest("JOBS_INVALID_ENV_VAR_NAME Invalid environment variable name in job request: %s", key)
		}
		if _, dup := reqKeys[key]; dup {
			return nil, badRequest("JOBS_DUPLICATE_ENV_VAR Duplicate environment variable %s from job request.", key)
		}
		reqKeys[key] = i
		inc := true
		if r.Include != nil {
			inc = *r.Include
		}
		out = append(out, &jobKV{Key: key, Value: *r.Value, Description: r.Description, Include: &inc,
			Notes: rawNotesPtr(r.Notes)})
	}
	// System variables are overridden by app variables with the same key.
	merged := []KeyValuePair{}
	appKeys := map[string]bool{}
	for _, kv := range appList {
		appKeys[kv.Key] = true
	}
	for _, kv := range sysList {
		if !appKeys[kv.Key] {
			merged = append(merged, kv)
		}
	}
	merged = append(merged, appList...)
	for _, kv := range merged {
		mode := "INCLUDE_BY_DEFAULT"
		if kv.InputMode != nil && *kv.InputMode != "" {
			mode = *kv.InputMode
		}
		ri, inReq := reqKeys[kv.Key]
		switch mode {
		case "INCLUDE_BY_DEFAULT":
			if inReq && reqList[ri].Include != nil && !*reqList[ri].Include {
				continue
			}
		case "INCLUDE_ON_DEMAND":
			if !inReq || (reqList[ri].Include != nil && !*reqList[ri].Include) {
				continue
			}
		}
		appVal := ""
		if kv.Value != nil {
			appVal = *kv.Value
		}
		if inReq {
			target := out[ri]
			if mode == "FIXED" && target.Value != appVal {
				return nil, badRequest("JOBS_FIXED_ENV_VAR_ERROR Environment variable %s is FIXED in the application and cannot be overridden.", kv.Key)
			}
			if target.Value == tapisEnvUnset {
				target.Value = appVal
			}
			if target.Notes == nil {
				target.Notes = rawNotesPtr(kv.Notes)
			}
			if kv.Description != nil && *kv.Description != "" {
				if isBlank(target.Description) {
					target.Description = kv.Description
				} else {
					d := *target.Description + "\n\n" + *kv.Description
					target.Description = &d
				}
			}
			continue
		}
		t := true
		out = append(out, &jobKV{Key: kv.Key, Value: appVal, Description: kv.Description, Include: &t,
			Notes: rawNotesPtr(kv.Notes)})
	}
	for _, kv := range out {
		if kv.Value == tapisEnvUnset {
			return nil, badRequest("JOBS_MISSING_ENV_VALUE Environment variable %s has no value (%s).", kv.Key, kv.Value)
		}
		if err := detectControlChars("envVariables", kv.Key, kv.Value); err != nil {
			return nil, err
		}
		if kv.Notes == nil {
			e := "{}"
			kv.Notes = &e
		}
	}
	return out, nil
}

func rawNotesPtr(raw json.RawMessage) *string {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		s := string(raw)
		return &s
	}
	s := buf.String()
	return &s
}

// extractFilename is TapisUtils.extractFilename: the last path segment of
// the URL's path (which starts at the third slash), "" for a trailing slash.
func extractFilename(u string) string {
	if u == "" || strings.HasSuffix(u, "/") {
		return ""
	}
	slashes := 0
	for i := 0; i < len(u); i++ {
		if u[i] == '/' {
			slashes++
			if slashes == 3 {
				p := u[i:]
				if q := strings.IndexAny(p, "?#"); q >= 0 {
					p = p[:q]
				}
				return path.Base(p)
			}
		}
	}
	return ""
}

var envKeyPattern = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// resolveFileInputs is SubmitContext.resolveFileInputs + resolveFileInputArrays
// + validateFileInputs.
func resolveFileInputs(req *reqSubmitJob, app *App) ([]*jobFileInput, error) {
	appInputs := app.JobAttributes.FileInputs
	strict := app.StrictFileInputs
	processed := map[string]bool{}
	out := []*jobFileInput{}

	complete := func(in *jobFileInput) error {
		name := strOr(in.Name, "unnamed")
		if in.SourceURL == "" {
			return badRequest("JOBS_NO_SOURCE_URL No source URL specified for input %s of application %s.", name, app.ID)
		}
		if in.TargetPath == "" || in.TargetPath == "*" {
			in.TargetPath = extractFilename(in.SourceURL)
		}
		if in.TargetPath == "" {
			return badRequest("JOBS_NO_TARGET_PATH No target path could be determined for input %s (%s) of application %s.", name, in.SourceURL, app.ID)
		}
		if hasParentTraversal(in.TargetPath) {
			return badRequest("TAPIS_PROHIBITED_DIR_PATTERN fileInputs.targetPath value cannot contain traversal pattern \"..\": %s", in.TargetPath)
		}
		if in.Notes == nil {
			e := "{}"
			in.Notes = &e
		}
		if in.AutoMountLocal == nil {
			t := true
			in.AutoMountLocal = &t
		}
		if in.EnvKey != nil && *in.EnvKey == "" {
			in.EnvKey = nil
		}
		return nil
	}
	fromReq := func(r reqFileInput) *jobFileInput {
		in := &jobFileInput{Name: r.Name, Description: r.Description, EnvKey: r.EnvKey, AutoMountLocal: r.AutoMountLocal,
			Notes: rawNotesPtr(r.Notes)}
		if r.SourceURL != nil {
			in.SourceURL = *r.SourceURL
		}
		if r.TargetPath != nil {
			in.TargetPath = *r.TargetPath
		}
		return in
	}
	fromApp := func(a AppFileInput) *jobFileInput {
		n := a.Name
		in := &jobFileInput{Name: &n, Description: a.Description, EnvKey: a.EnvKey, AutoMountLocal: a.AutoMountLocal,
			Notes: rawNotesPtr(a.Notes)}
		if a.SourceURL != nil {
			in.SourceURL = *a.SourceURL
		}
		if a.TargetPath != nil {
			in.TargetPath = *a.TargetPath
		}
		if a.InputMode == nil || *a.InputMode == "OPTIONAL" {
			in.Optional = true
		}
		return in
	}

	for _, r := range req.FileInputs {
		in := fromReq(r)
		if isBlank(r.Name) {
			if strict {
				return nil, badRequest("JOBS_UNNAMED_FILE_INPUT Application %s requires all file inputs to be named (strictFileInputs); unnamed input: %s", app.ID, in.SourceURL)
			}
			in.Name = nil
			if err := complete(in); err != nil {
				return nil, err
			}
			out = append(out, in)
			continue
		}
		name := *r.Name
		var def *AppFileInput
		for i := range appInputs {
			if appInputs[i].Name == name {
				def = &appInputs[i]
			}
		}
		if strict && def == nil {
			return nil, badRequest("JOBS_NO_FILE_INPUT_DEFINITION Application %s does not define a file input named %s.", app.ID, name)
		}
		if processed[name] {
			return nil, badRequest("JOBS_DUPLICATE_FILE_INPUT Application %s file input %s was specified more than once.", app.ID, name)
		}
		processed[name] = true
		if def == nil {
			if err := complete(in); err != nil {
				return nil, err
			}
			out = append(out, in)
			continue
		}
		mode := "OPTIONAL"
		if def.InputMode != nil {
			mode = *def.InputMode
		}
		if mode == "FIXED" {
			if in.SourceURL != "" && (def.SourceURL == nil || in.SourceURL != *def.SourceURL) {
				return nil, badRequest("JOBS_FIXED_INPUT_ERROR Application %s input %s is FIXED; sourceUrl cannot be changed.", app.ID, name)
			}
			in = fromApp(*def)
			in.Optional = false
			if err := complete(in); err != nil {
				return nil, err
			}
			out = append(out, in)
			continue
		}
		if in.SourceURL == "" && def.SourceURL != nil {
			in.SourceURL = *def.SourceURL
		}
		if in.SourceURL == "" {
			if mode == "OPTIONAL" {
				continue
			}
			return nil, badRequest("JOBS_NO_SOURCE_URL No source URL specified for input %s of application %s.", name, app.ID)
		}
		if in.TargetPath == "" && def.TargetPath != nil {
			in.TargetPath = *def.TargetPath
		}
		if in.AutoMountLocal == nil {
			in.AutoMountLocal = def.AutoMountLocal
		}
		if def.Description != nil {
			if in.Description == nil {
				in.Description = def.Description
			} else {
				d := *def.Description + "\n\n" + *in.Description
				in.Description = &d
			}
		}
		if in.Notes == nil {
			in.Notes = rawNotesPtr(def.Notes)
		}
		if in.EnvKey == nil || *in.EnvKey == "" {
			in.EnvKey = def.EnvKey
		}
		in.Optional = mode == "OPTIONAL"
		if err := complete(in); err != nil {
			return nil, err
		}
		out = append(out, in)
	}
	for _, a := range appInputs {
		if processed[a.Name] {
			continue
		}
		if (a.InputMode == nil || *a.InputMode == "OPTIONAL") && (isBlank(a.SourceURL) || isBlank(a.TargetPath)) {
			continue
		}
		in := fromApp(a)
		if err := complete(in); err != nil {
			return nil, err
		}
		out = append(out, in)
	}
	// File input arrays expand into individual inputs under targetDir.
	for _, arr := range req.FileInputArrays {
		for _, src := range arr.SourceURLs {
			in := &jobFileInput{Name: arr.Name, Description: arr.Description, SourceURL: src}
			fn := extractFilename(src)
			if !isBlank(arr.TargetDir) {
				in.TargetPath = path.Join(*arr.TargetDir, fn)
			} else {
				in.TargetPath = fn
			}
			if err := complete(in); err != nil {
				return nil, err
			}
			out = append(out, in)
		}
	}
	for _, in := range out {
		in.SourceURL = normalizeTapisLocal(in.SourceURL)
		fn := strOr(in.Name, "unnamed")
		if err := detectControlChars("fileInputs", fn, in.SourceURL); err != nil {
			return nil, err
		}
		if err := detectControlChars("fileInputs", fn, in.TargetPath); err != nil {
			return nil, err
		}
		if in.EnvKey != nil && (strings.HasPrefix(*in.EnvKey, tapisEnvPrefix) || !envKeyPattern.MatchString(*in.EnvKey)) {
			return nil, badRequest("JOBS_INVALID_INPUT_ENVKEY Input %s has an invalid envKey: %s", fn, *in.EnvKey)
		}
		if !isTapisLocal(in.SourceURL) && !weakURIPattern.MatchString(in.SourceURL) {
			return nil, badRequest("TAPIS_INVALID_PARAMETER Invalid sourceUrl for input %s: %s", fn, in.SourceURL)
		}
	}
	return out, nil
}

const tapisLocalPrefix = "tapislocal://"
const tapisLocalFull = "tapislocal://exec.tapis/"

func isTapisLocal(u string) bool { return strings.HasPrefix(u, tapisLocalPrefix) }

func normalizeTapisLocal(u string) string {
	if !isTapisLocal(u) || strings.HasPrefix(u, tapisLocalFull) {
		return u
	}
	rest := strings.TrimPrefix(u, tapisLocalPrefix)
	if i := strings.Index(rest, "/"); i >= 0 {
		return tapisLocalFull + rest[i+1:]
	}
	return u
}

// ---------------------------------------------------------------------------
// Status bookkeeping
// ---------------------------------------------------------------------------

// recordEventLocked appends a JOB_NEW_STATUS history event. s.mu must be held.
func (s *Server) recordEventLocked(js *jobState, newStatus, oldStatus string) {
	msg := "The job has transitioned to a new status: " + newStatus + "."
	if oldStatus != "" {
		msg += " The previous job status was " + oldStatus + "."
	}
	j := &js.job
	var desc any
	if isTerminal(newStatus) {
		desc = struct {
			NewJobStatus     string  `json:"newJobStatus"`
			OldJobStatus     *string `json:"oldJobStatus"`
			Condition        *string `json:"condition"`
			RemoteJobID      *string `json:"remoteJobId"`
			RemoteJobID2     *string `json:"remoteJobId2"`
			RemoteOutcome    *string `json:"remoteOutcome"`
			RemoteResultInfo *string `json:"remoteResultInfo"`
			RemoteQueue      *string `json:"remoteQueue"`
			RemoteSubmitted  *jtime  `json:"remoteSubmitted"`
			RemoteStarted    *jtime  `json:"remoteStarted"`
			RemoteEnded      *jtime  `json:"remoteEnded"`
			JobName          string  `json:"jobName"`
			JobUUID          string  `json:"jobUuid"`
			JobOwner         string  `json:"jobOwner"`
			Message          string  `json:"message"`
		}{newStatus, nilIfEmpty(oldStatus), j.Condition, j.RemoteJobID, j.RemoteJobID2, j.RemoteOutcome,
			j.RemoteResultInfo, j.RemoteQueue, j.RemoteSubmitted, j.RemoteStarted, j.RemoteEnded,
			j.Name, j.UUID, j.Owner, msg}
	} else {
		desc = struct {
			NewJobStatus string  `json:"newJobStatus"`
			OldJobStatus *string `json:"oldJobStatus"`
			JobName      string  `json:"jobName"`
			JobUUID      string  `json:"jobUuid"`
			JobOwner     string  `json:"jobOwner"`
			Message      string  `json:"message"`
		}{newStatus, nilIfEmpty(oldStatus), j.Name, j.UUID, j.Owner, msg}
	}
	b, _ := json.Marshal(desc)
	js.history = append(js.history, historyEvent{Event: "JOB_NEW_STATUS", Created: jtime(time.Now().UTC()),
		EventDetail: newStatus, Description: string(b)})
}

func nilIfEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// setStatus is JobsDao.setStatus: update status and lastMessage, maintain
// timestamps and condition defaults, and record a history event.
func (s *Server) setStatus(js *jobState, newStatus, msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setStatusLocked(js, newStatus, msg)
}

func (s *Server) setStatusLocked(js *jobState, newStatus, msg string) {
	j := &js.job
	old := j.Status
	if msg == "" {
		msg = "Setting job status to " + newStatus + "."
	}
	now := jtime(time.Now().UTC())
	if newStatus == StatusBlocked && old != StatusBlocked {
		j.BlockedCount++
	}
	switch {
	case newStatus == StatusRunning:
		if j.RemoteStarted == nil {
			t := now
			j.RemoteStarted = &t
		}
	case isTerminal(newStatus):
		if j.Ended == nil {
			t := now
			j.Ended = &t
		}
		if j.Condition == nil {
			switch newStatus {
			case StatusFinished:
				j.Condition = strPtr("NORMAL_COMPLETION")
			case StatusCancelled:
				j.Condition = strPtr("CANCELLED_BY_USER")
			default:
				j.Condition = strPtr("JOB_INTERNAL_ERROR")
			}
		}
	case old == StatusSubmittingJob && newStatus == StatusQueued:
		t := now
		j.RemoteSubmitted = &t
	}
	j.Status = newStatus
	j.LastMessage = msg
	j.LastUpdated = now
	s.recordEventLocked(js, newStatus, old)
	s.log.Info("job status", "uuid", j.UUID, "from", old, "to", newStatus, "message", msg)
}

// setCondition sets the condition once (Job.setCondition is one-time).
func (s *Server) setCondition(js *jobState, cond string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if js.job.Condition == nil {
		js.job.Condition = &cond
	}
}

func (s *Server) snapshot(js *jobState) Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := js.job
	j.Tags = append([]string{}, js.job.Tags...)
	return j
}

func (s *Server) lookupJob(uuid, user string) (*jobState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	js, ok := s.jobs[uuid]
	if !ok || js.job.Owner != user {
		return nil, false
	}
	return js, true
}

// GetJob returns a snapshot of a job (test helper).
func (s *Server) GetJob(uuid string) (Job, bool) {
	s.mu.Lock()
	js, ok := s.jobs[uuid]
	s.mu.Unlock()
	if !ok {
		return Job{}, false
	}
	return s.snapshot(js), true
}

// BlockJob forces a job into the BLOCKED state for d at its next state
// transition (or immediately while it is RUNNING), after which it resumes
// from the status it was in, as a job leaving Tapis recovery does.
func (s *Server) BlockJob(uuid string, d time.Duration) error {
	s.mu.Lock()
	js, ok := s.jobs[uuid]
	s.mu.Unlock()
	if !ok {
		return errors.New("minitapis: no such job " + uuid)
	}
	select {
	case js.blockCh <- d:
		return nil
	default:
		return errors.New("minitapis: too many pending block requests")
	}
}

// ---------------------------------------------------------------------------
// HTTP handlers
// ---------------------------------------------------------------------------

func (s *Server) handleSubmit(w http.ResponseWriter, r *http.Request) {
	user := userFrom(r)
	body, err := readBody(r)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, "JOBS_JSON_READ_ERROR "+err.Error())
		return
	}
	req, err := decodeSubmit(body)
	if err != nil {
		s.writeJobErr(w, err)
		return
	}
	js, err := s.newJob(user, req)
	if err != nil {
		s.log.Info("job rejected", "user", user, "err", err)
		s.writeJobErr(w, err)
		return
	}
	snap := s.snapshot(js)
	s.startJob(js)
	// The spec says 201; JobSubmitResource returns Status.OK.
	s.writeSuccess(w, http.StatusOK, fmt.Sprintf("JOBS_CREATED Job %s created.", snap.UUID), snap)
}

func (s *Server) writeJobErr(w http.ResponseWriter, err error) {
	if ae, ok := err.(*apiError); ok {
		s.writeError(w, ae.code, ae.msg)
		return
	}
	s.writeError(w, http.StatusInternalServerError, err.Error())
}

// writeJobNotFound reproduces the Jobs service's 404: HTTP 404 with a
// *success* envelope whose result is {"name": uuid}.
func (s *Server) writeJobNotFound(w http.ResponseWriter, what, uuid string) {
	s.writeSuccess(w, http.StatusNotFound, fmt.Sprintf("TAPIS_NOT_FOUND %s not found: %s", what, uuid),
		map[string]string{"name": uuid})
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	uuid := r.PathValue("uuid")
	js, ok := s.lookupJob(uuid, userFrom(r))
	if !ok {
		s.writeJobNotFound(w, "Job", uuid)
		return
	}
	s.writeSuccess(w, http.StatusOK, fmt.Sprintf("JOBS_RETRIEVED Job %s retrieved.", uuid), s.snapshot(js))
}

func (s *Server) handleJobStatus(w http.ResponseWriter, r *http.Request) {
	uuid := r.PathValue("uuid")
	js, ok := s.lookupJob(uuid, userFrom(r))
	if !ok {
		s.writeJobNotFound(w, "Job", uuid)
		return
	}
	j := s.snapshot(js)
	s.writeSuccess(w, http.StatusOK, fmt.Sprintf("JOBS_STATUS_RETRIEVED Status of the Job %s retrieved.", uuid),
		map[string]any{"status": j.Status, "condition": j.Condition})
}

func (s *Server) handleJobHistory(w http.ResponseWriter, r *http.Request) {
	user := userFrom(r)
	uuid := r.PathValue("uuid")
	js, ok := s.lookupJob(uuid, user)
	if !ok {
		s.writeJobNotFound(w, "Job", uuid)
		return
	}
	limit, _ := queryInt(r, "limit", 100)
	skip, _ := queryInt(r, "skip", 0)
	s.mu.Lock()
	hist := append([]historyEvent{}, js.history...)
	s.mu.Unlock()
	total := len(hist)
	hist = page(hist, skip, limit)
	s.writeJava(w, http.StatusOK, "success",
		fmt.Sprintf("JOBS_HISTORY_RETRIEVED Job %s history retrieved for user %s tenant %s", uuid, user, s.cfg.TenantID),
		hist, map[string]any{"recordCount": len(hist), "recordLimit": limit, "recordsSkipped": skip,
			"orderBy": nil, "startAfter": nil, "totalCount": total})
}

func (s *Server) handleCancel(w http.ResponseWriter, r *http.Request) {
	user := userFrom(r)
	uuid := r.PathValue("uuid")
	js, ok := s.lookupJob(uuid, user)
	if !ok {
		s.writeJobNotFound(w, "Job", uuid)
		return
	}
	j := s.snapshot(js)
	if isTerminal(j.Status) {
		s.writeJava(w, http.StatusConflict, "error",
			fmt.Sprintf("JOBSAPI_IN_TERM_STATE Job in terminal state. Cannot be cancelled. %s JobUuid: %s State: %s", s.authMsg(user), uuid, j.Status),
			map[string]string{"name": uuid}, nil)
		return
	}
	js.cancelOnce.Do(func() { close(js.cancelCh) })
	s.log.Info("job cancel requested", "uuid", uuid, "user", user)
	s.writeSuccess(w, http.StatusOK,
		fmt.Sprintf("JOBS_JOB_CANCEL_ACCEPTED_DETAILS Request to cancel job %s has been accepted. If the job is in a terminal state, the request will have no effect. If the job is transitioning between active and blocked states, another cancel request may need to be sent.", uuid),
		map[string]string{"message": fmt.Sprintf("JOBS_JOB_CANCEL_ACCEPTED Request to cancel job %s has been accepted.", uuid)})
}

// jobListDTO is JobListDTO.
type jobListDTO struct {
	UUID            string  `json:"uuid"`
	Name            string  `json:"name"`
	Owner           string  `json:"owner"`
	AppID           string  `json:"appId"`
	Created         jtime   `json:"created"`
	Status          string  `json:"status"`
	Condition       *string `json:"condition"`
	RemoteStarted   *jtime  `json:"remoteStarted"`
	Ended           *jtime  `json:"ended"`
	Tenant          string  `json:"tenant"`
	ExecSystemID    string  `json:"execSystemId"`
	ArchiveSystemID string  `json:"archiveSystemId"`
	AppVersion      string  `json:"appVersion"`
	LastUpdated     jtime   `json:"lastUpdated"`
}

var orderByPattern = regexp.MustCompile(`^\s*([A-Za-z]+)\s*(?:\(\s*(asc|desc)\s*\))?\s*$`)

func (s *Server) handleJobList(w http.ResponseWriter, r *http.Request) {
	s.listJobs(w, r, nil, "JOBS_LIST_RETRIVED Jobs list for the user %s in the tenant %s retrived.")
}

// searchFields are the job columns GET /v3/jobs/search accepts, and the
// operators each allows (SearchUtils.ALLOWED_OPS_BY_TYPE: text columns
// compare, the tags array overlaps).
var searchFields = map[string]map[string]bool{
	"uuid":         {"eq": true, "neq": true, "in": true, "nin": true},
	"name":         {"eq": true, "neq": true, "in": true, "nin": true},
	"status":       {"eq": true, "neq": true, "in": true, "nin": true},
	"appid":        {"eq": true, "neq": true, "in": true, "nin": true},
	"execsystemid": {"eq": true, "neq": true, "in": true, "nin": true},
	"tags":         {"contains": true, "ncontains": true, "in": true, "nin": true},
}

// searchReserved are query parameters that are not search conditions.
var searchReserved = map[string]bool{"limit": true, "skip": true, "orderby": true, "computetotal": true,
	"select": true, "listtype": true, "startafter": true}

// handleJobSearch is GET /v3/jobs/search: <field>.<op>=<value> conditions,
// ANDed. A list value is comma-separated. On the tags array, in/contains
// match a job carrying any of the values (Postgres &&).
func (s *Server) handleJobSearch(w http.ResponseWriter, r *http.Request) {
	type cond struct {
		field, op string
		vals      []string
	}
	var conds []cond
	for k, vs := range r.URL.Query() {
		if searchReserved[strings.ToLower(k)] {
			continue
		}
		field, op, ok := strings.Cut(k, ".")
		ops, known := searchFields[strings.ToLower(field)]
		if !ok || !known {
			s.writeError(w, http.StatusBadRequest, "SEARCH_DB_NO_COLUMN Search column not found: "+field)
			return
		}
		if !ops[strings.ToLower(op)] {
			s.writeError(w, http.StatusBadRequest, fmt.Sprintf("SEARCH_DB_INVALID_SEARCH_OP Invalid search operator %s for column %s", op, field))
			return
		}
		for _, v := range vs {
			c := cond{field: strings.ToLower(field), op: strings.ToLower(op), vals: []string{v}}
			if c.op != "eq" && c.op != "neq" {
				c.vals = strings.Split(v, ",")
			}
			conds = append(conds, c)
		}
	}
	match := func(j *Job) bool {
		for _, c := range conds {
			var have []string
			switch c.field {
			case "uuid":
				have = []string{j.UUID}
			case "name":
				have = []string{j.Name}
			case "status":
				have = []string{j.Status}
			case "appid":
				have = []string{j.AppID}
			case "execsystemid":
				have = []string{j.ExecSystemID}
			case "tags":
				have = j.Tags
			}
			any := false
			for _, h := range have {
				if slices.Contains(c.vals, h) {
					any = true
				}
			}
			if any == (c.op == "neq" || c.op == "nin" || c.op == "ncontains") {
				return false
			}
		}
		return true
	}
	s.listJobs(w, r, match, "JOBS_SEARCH_RESULT_LIST_RETRIEVED Jobs search list for the user %s in the tenant %s retrieved.")
}

// listJobs answers /v3/jobs/list and /v3/jobs/search with the jobs that
// pass match (all when nil).
func (s *Server) listJobs(w http.ResponseWriter, r *http.Request, match func(*Job) bool, msg string) {
	user := userFrom(r)
	limit, err1 := queryInt(r, "limit", 100)
	skip, err2 := queryInt(r, "skip", 0)
	if err1 != nil || err2 != nil {
		s.writeError(w, http.StatusBadRequest, "TAPIS_INVALID_PARAMETER limit and skip must be integers")
		return
	}
	listType := r.URL.Query().Get("listType")
	s.mu.Lock()
	var all []jobListDTO
	for _, js := range s.jobOrder {
		j := js.job
		if listType != "ALL_JOBS" && j.Owner != user {
			continue
		}
		if match != nil && !match(&j) {
			continue
		}
		all = append(all, jobListDTO{UUID: j.UUID, Name: j.Name, Owner: j.Owner, AppID: j.AppID, Created: j.Created,
			Status: j.Status, Condition: j.Condition, RemoteStarted: j.RemoteStarted, Ended: j.Ended, Tenant: j.Tenant,
			ExecSystemID: j.ExecSystemID, ArchiveSystemID: j.ArchiveSystemID, AppVersion: j.AppVersion, LastUpdated: j.LastUpdated})
	}
	s.mu.Unlock()
	var orderBy any
	if ob := r.URL.Query().Get("orderBy"); ob != "" {
		orderBy = ob
		var keys []struct {
			field string
			desc  bool
		}
		for _, part := range strings.Split(ob, ",") {
			m := orderByPattern.FindStringSubmatch(part)
			if m == nil {
				s.writeError(w, http.StatusBadRequest, "TAPIS_INVALID_ORDERBY Invalid orderBy: "+ob)
				return
			}
			keys = append(keys, struct {
				field string
				desc  bool
			}{m[1], m[2] == "desc"})
		}
		sort.SliceStable(all, func(a, b int) bool {
			for _, k := range keys {
				c := compareDTO(all[a], all[b], k.field)
				if c == 0 {
					continue
				}
				if k.desc {
					return c > 0
				}
				return c < 0
			}
			return false
		})
	}
	total := -1
	if queryBool(r, "computeTotal") {
		total = len(all)
	}
	all = page(all, skip, limit)
	if all == nil {
		all = []jobListDTO{}
	}
	s.writeJava(w, http.StatusOK, "success",
		fmt.Sprintf(msg, user, s.cfg.TenantID),
		all, map[string]any{"recordCount": len(all), "recordLimit": limit, "recordsSkipped": skip,
			"orderBy": orderBy, "startAfter": nil, "totalCount": total})
}

func compareDTO(a, b jobListDTO, field string) int {
	switch strings.ToLower(field) {
	case "created":
		return time.Time(a.Created).Compare(time.Time(b.Created))
	case "lastupdated":
		return time.Time(a.LastUpdated).Compare(time.Time(b.LastUpdated))
	case "name":
		return strings.Compare(a.Name, b.Name)
	case "status":
		return strings.Compare(a.Status, b.Status)
	case "uuid":
		return strings.Compare(a.UUID, b.UUID)
	case "appid":
		return strings.Compare(a.AppID, b.AppID)
	}
	return 0
}

func readBody(r *http.Request) ([]byte, error) {
	var buf bytes.Buffer
	_, err := buf.ReadFrom(http.MaxBytesReader(nil, r.Body, 16<<20))
	return buf.Bytes(), err
}
