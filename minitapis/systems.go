package minitapis

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// KeyValuePair is the Tapis key/value type used for env variables.
type KeyValuePair struct {
	Key         string          `json:"key"`
	Value       *string         `json:"value"`
	Description *string         `json:"description,omitempty"`
	InputMode   *string         `json:"inputMode,omitempty"`
	Include     *bool           `json:"include,omitempty"`
	Notes       json.RawMessage `json:"notes,omitempty"`
}

// JobRuntime is an element of a system's jobRuntimes.
type JobRuntime struct {
	RuntimeType string  `json:"runtimeType"`
	Version     *string `json:"version"`
}

// LogicalQueue is a Tapis batch logical queue.
type LogicalQueue struct {
	Name            string `json:"name"`
	HpcQueueName    string `json:"hpcQueueName"`
	MaxJobs         int    `json:"maxJobs"`
	MaxJobsPerUser  int    `json:"maxJobsPerUser"`
	MinNodeCount    int    `json:"minNodeCount"`
	MaxNodeCount    int    `json:"maxNodeCount"`
	MinCoresPerNode int    `json:"minCoresPerNode"`
	MaxCoresPerNode int    `json:"maxCoresPerNode"`
	MinMemoryMB     int    `json:"minMemoryMB"`
	MaxMemoryMB     int    `json:"maxMemoryMB"`
	MinMinutes      int    `json:"minMinutes"`
	MaxMinutes      int    `json:"maxMinutes"`
}

// System is a Tapis system definition as returned by GET /v3/systems/{id}.
type System struct {
	Tenant                   string          `json:"tenant"`
	ID                       string          `json:"id"`
	Description              *string         `json:"description"`
	SystemType               string          `json:"systemType"`
	Owner                    string          `json:"owner"`
	Host                     string          `json:"host"`
	Enabled                  bool            `json:"enabled"`
	EffectiveUserID          string          `json:"effectiveUserId"`
	DefaultAuthnMethod       string          `json:"defaultAuthnMethod"`
	AuthnCredential          any             `json:"authnCredential"`
	BucketName               *string         `json:"bucketName"`
	RootDir                  string          `json:"rootDir"`
	Port                     int             `json:"port"`
	UseProxy                 bool            `json:"useProxy"`
	ProxyHost                *string         `json:"proxyHost"`
	ProxyPort                int             `json:"proxyPort"`
	DtnSystemID              *string         `json:"dtnSystemId"`
	CanExec                  bool            `json:"canExec"`
	CanRunBatch              bool            `json:"canRunBatch"`
	EnableCmdPrefix          bool            `json:"enableCmdPrefix"`
	MpiCmd                   *string         `json:"mpiCmd"`
	JobRuntimes              []JobRuntime    `json:"jobRuntimes"`
	JobWorkingDir            *string         `json:"jobWorkingDir"`
	JobEnvVariables          []KeyValuePair  `json:"jobEnvVariables"`
	JobMaxJobs               int             `json:"jobMaxJobs"`
	JobMaxJobsPerUser        int             `json:"jobMaxJobsPerUser"`
	BatchScheduler           *string         `json:"batchScheduler"`
	BatchLogicalQueues       []LogicalQueue  `json:"batchLogicalQueues"`
	BatchDefaultLogicalQueue *string         `json:"batchDefaultLogicalQueue"`
	BatchSchedulerProfile    *string         `json:"batchSchedulerProfile"`
	Tags                     []string        `json:"tags"`
	Notes                    json.RawMessage `json:"notes"`
	ImportRefID              *string         `json:"importRefId"`
	UUID                     string          `json:"uuid"`
	Deleted                  bool            `json:"deleted"`
	Created                  jtime           `json:"created"`
	Updated                  jtime           `json:"updated"`

	hostRoot string // absolute host path of rootDir under the data dir
}

// reqPostSystem uses pointers so required attributes can be detected.
type reqPostSystem struct {
	ID                       *string         `json:"id"`
	Description              *string         `json:"description"`
	SystemType               *string         `json:"systemType"`
	Owner                    *string         `json:"owner"`
	Host                     *string         `json:"host"`
	Enabled                  *bool           `json:"enabled"`
	EffectiveUserID          *string         `json:"effectiveUserId"`
	DefaultAuthnMethod       *string         `json:"defaultAuthnMethod"`
	BucketName               *string         `json:"bucketName"`
	RootDir                  *string         `json:"rootDir"`
	Port                     *int            `json:"port"`
	DtnSystemID              *string         `json:"dtnSystemId"`
	CanExec                  *bool           `json:"canExec"`
	CanRunBatch              *bool           `json:"canRunBatch"`
	EnableCmdPrefix          *bool           `json:"enableCmdPrefix"`
	MpiCmd                   *string         `json:"mpiCmd"`
	JobRuntimes              []JobRuntime    `json:"jobRuntimes"`
	JobWorkingDir            *string         `json:"jobWorkingDir"`
	JobEnvVariables          []KeyValuePair  `json:"jobEnvVariables"`
	JobMaxJobs               *int            `json:"jobMaxJobs"`
	JobMaxJobsPerUser        *int            `json:"jobMaxJobsPerUser"`
	BatchScheduler           *string         `json:"batchScheduler"`
	BatchLogicalQueues       []LogicalQueue  `json:"batchLogicalQueues"`
	BatchDefaultLogicalQueue *string         `json:"batchDefaultLogicalQueue"`
	BatchSchedulerProfile    *string         `json:"batchSchedulerProfile"`
	Tags                     []string        `json:"tags"`
	Notes                    json.RawMessage `json:"notes"`
}

var (
	idPattern   = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9]|[-._~])*$`)
	hostPattern = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9._-])*$`)
)

// apiError is a validation/lookup failure that maps to an HTTP status.
type apiError struct {
	code int
	msg  string
}

func (e *apiError) Error() string { return e.msg }

func badRequest(format string, a ...any) *apiError {
	return &apiError{http.StatusBadRequest, fmt.Sprintf(format, a...)}
}

// CreateSystemJSON creates a system from a ReqPostSystem JSON document, as
// POST /v3/systems would for owner (seeding helper).
func (s *Server) CreateSystemJSON(owner string, raw []byte) error {
	var req reqPostSystem
	if err := json.Unmarshal(raw, &req); err != nil {
		return err
	}
	_, err := s.createSystem(owner, &req)
	return err
}

func (s *Server) createSystem(apiUser string, req *reqPostSystem) (*System, error) {
	var missing []string
	need := func(ok bool, name string) {
		if !ok {
			missing = append(missing, name)
		}
	}
	need(req.ID != nil && *req.ID != "", "id")
	need(req.SystemType != nil && *req.SystemType != "", "systemType")
	need(req.Host != nil && *req.Host != "", "host")
	need(req.DefaultAuthnMethod != nil && *req.DefaultAuthnMethod != "", "defaultAuthnMethod")
	need(req.CanExec != nil, "canExec")
	if len(missing) > 0 {
		return nil, badRequest("SYSLIB_CREATE_MISSING_ATTR Missing required attribute(s): %s", strings.Join(missing, ", "))
	}
	id := *req.ID
	var errs []string
	if !idPattern.MatchString(id) || len(id) > 80 {
		errs = append(errs, "SYSLIB_INVALID_STR_ATTR Invalid attribute: id. Value: "+id)
	}
	if !hostPattern.MatchString(*req.Host) {
		errs = append(errs, "SYSLIB_INVALID_STR_ATTR Invalid attribute: host. Value: "+*req.Host)
	}
	sysType := strings.ToUpper(*req.SystemType)
	switch sysType {
	case "LINUX":
	case "S3", "IRODS", "GLOBUS":
		errs = append(errs, "MINITAPIS_UNSUPPORTED_SYSTEM_TYPE minitapis only implements LINUX systems. Type: "+sysType)
	default:
		errs = append(errs, "SYSLIB_INVALID_STR_ATTR Invalid attribute: systemType. Value: "+sysType)
	}
	owner := apiUser
	if req.Owner != nil && *req.Owner != "" {
		owner = strings.ReplaceAll(*req.Owner, "${apiUserId}", apiUser)
	}
	rootDir := ""
	if req.RootDir != nil {
		rootDir = *req.RootDir
	}
	if rootDir == "" {
		errs = append(errs, "SYSLIB_LINUX_NOROOTDIR For a LINUX system rootDir is required.")
	} else {
		var err error
		rootDir, err = s.resolveRootDir(rootDir, apiUser, owner)
		if err != nil {
			errs = append(errs, err.Error())
		} else if !strings.HasPrefix(rootDir, "/") {
			errs = append(errs, "SYSLIB_LINUX_ROOTDIR_NOSLASH For a LINUX system rootDir must begin with /. rootDir: "+rootDir)
		} else if hasParentTraversal(rootDir) {
			errs = append(errs, "SYSLIB_INVALID_STR_ATTR rootDir may not contain \"..\": "+rootDir)
		}
	}
	canExec := *req.CanExec
	canRunBatch := req.CanRunBatch != nil && *req.CanRunBatch
	if canExec {
		if req.JobWorkingDir == nil || *req.JobWorkingDir == "" {
			errs = append(errs, "SYSLIB_CANEXEC_NO_JOBWORKINGDIR_INPUT If system can execute jobs then jobWorkingDir must be set.")
		}
		if len(req.JobRuntimes) == 0 {
			errs = append(errs, "SYSLIB_CANEXEC_NO_JOBRUNTIME_INPUT If system can execute jobs then at least one job runtime must be specified.")
		}
		for _, rt := range req.JobRuntimes {
			switch rt.RuntimeType {
			case "DOCKER", "SINGULARITY", "ZIP":
			default:
				errs = append(errs, "SYSLIB_INVALID_RUNTIME Invalid runtimeType: "+rt.RuntimeType)
			}
		}
	}
	var defQueue *string
	if canRunBatch {
		if req.BatchScheduler == nil || *req.BatchScheduler == "" {
			errs = append(errs, "SYSLIB_ISBATCH_NOSCHED If system uses a batch scheduler then batchScheduler must be specified.")
		}
		if len(req.BatchLogicalQueues) == 0 {
			errs = append(errs, "SYSLIB_ISBATCH_NOQUEUES If system uses a batch scheduler then batchLogicalQueues must be specified.")
		}
		for _, q := range req.BatchLogicalQueues {
			if q.Name == "" || q.HpcQueueName == "" {
				errs = append(errs, "SYSLIB_ISBATCH_QUEUE_INVALID Each logical queue requires name and hpcQueueName.")
			}
		}
		defQueue = req.BatchDefaultLogicalQueue
		if (defQueue == nil || *defQueue == "") && len(req.BatchLogicalQueues) == 1 {
			defQueue = strPtr(req.BatchLogicalQueues[0].Name)
		}
		if (defQueue == nil || *defQueue == "") && len(req.BatchLogicalQueues) > 1 {
			errs = append(errs, "SYSLIB_ISBATCH_NODEFAULTQ If system uses a batch scheduler with more than one queue then batchDefaultLogicalQueue must be specified.")
		}
		if defQueue != nil && *defQueue != "" {
			found := false
			for _, q := range req.BatchLogicalQueues {
				found = found || q.Name == *defQueue
			}
			if !found {
				errs = append(errs, "SYSLIB_ISBATCH_DEFAULTQ_NOTIN_LIST Default logical queue is not in the list: "+*defQueue)
			}
		}
	}
	if len(errs) > 0 {
		return nil, badRequest("SYSLIB_CREATE_INVALID_ERRORLIST Unable to create/update system due to invalid input. %s System: %s\n  %s",
			s.authMsg(apiUser), id, strings.Join(errs, "\n  "))
	}

	now := jtime(time.Now().UTC())
	sys := &System{
		Tenant:                s.cfg.TenantID,
		ID:                    id,
		Description:           req.Description,
		SystemType:            sysType,
		Owner:                 owner,
		Host:                  *req.Host,
		Enabled:               req.Enabled == nil || *req.Enabled,
		EffectiveUserID:       "${apiUserId}",
		DefaultAuthnMethod:    *req.DefaultAuthnMethod,
		BucketName:            req.BucketName,
		RootDir:               rootDir,
		Port:                  22,
		ProxyPort:             -1,
		DtnSystemID:           req.DtnSystemID,
		CanExec:               canExec,
		CanRunBatch:           canRunBatch,
		EnableCmdPrefix:       req.EnableCmdPrefix != nil && *req.EnableCmdPrefix,
		MpiCmd:                req.MpiCmd,
		JobRuntimes:           req.JobRuntimes,
		JobWorkingDir:         req.JobWorkingDir,
		JobEnvVariables:       req.JobEnvVariables,
		JobMaxJobs:            -1,
		JobMaxJobsPerUser:     -1,
		BatchScheduler:        req.BatchScheduler,
		BatchLogicalQueues:    req.BatchLogicalQueues,
		BatchSchedulerProfile: req.BatchSchedulerProfile,
		Tags:                  req.Tags,
		Notes:                 req.Notes,
		UUID:                  newUUID(),
		Created:               now,
		Updated:               now,
	}
	if canRunBatch {
		sys.BatchDefaultLogicalQueue = defQueue
	}
	if req.EffectiveUserID != nil && *req.EffectiveUserID != "" {
		sys.EffectiveUserID = strings.ReplaceAll(*req.EffectiveUserID, "${owner}", owner)
	}
	if req.Port != nil && *req.Port > 0 {
		sys.Port = *req.Port
	}
	if req.JobMaxJobs != nil {
		sys.JobMaxJobs = *req.JobMaxJobs
	}
	if req.JobMaxJobsPerUser != nil {
		sys.JobMaxJobsPerUser = *req.JobMaxJobsPerUser
	}
	if sys.Tags == nil {
		sys.Tags = []string{}
	}
	if sys.JobRuntimes == nil {
		sys.JobRuntimes = []JobRuntime{}
	}
	if sys.JobEnvVariables == nil {
		sys.JobEnvVariables = []KeyValuePair{}
	}
	if sys.BatchLogicalQueues == nil {
		sys.BatchLogicalQueues = []LogicalQueue{}
	}
	if len(sys.Notes) == 0 || string(sys.Notes) == "null" {
		sys.Notes = json.RawMessage("{}")
	}

	// Each host gets one simulated filesystem; rootDir lives inside it.
	hostRoot := filepath.Join(s.hostDir(sys.Host), filepath.FromSlash(strings.TrimPrefix(rootDir, "/")))
	if err := os.MkdirAll(hostRoot, 0o755); err != nil {
		return nil, &apiError{http.StatusInternalServerError, "MINITAPIS_ROOTDIR_CREATE " + err.Error()}
	}
	if real, err := filepath.EvalSymlinks(hostRoot); err == nil {
		hostRoot = real
	}
	sys.hostRoot = hostRoot

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.systems[id]; ok {
		return nil, &apiError{http.StatusConflict, fmt.Sprintf("SYSAPI_SYS_EXISTS System already exists. %s System: %s", s.authMsg(apiUser), id)}
	}
	s.systems[id] = sys
	s.log.Info("system created", "id", id, "host", sys.Host, "rootDir", rootDir, "hostRoot", hostRoot)
	return sys, nil
}

// hostDir is the simulated "/" of a host.
func (s *Server) hostDir(host string) string {
	return filepath.Join(s.cfg.DataDir, "hosts", host)
}

// HostPath maps an absolute path on a simulated host to the real path under
// the data directory (test helper).
func (s *Server) HostPath(host, p string) string {
	return filepath.Join(s.hostDir(host), filepath.FromSlash(strings.TrimPrefix(path.Clean("/"+p), "/")))
}

// SystemRoot returns the real directory backing a system's rootDir.
func (s *Server) SystemRoot(id string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sys, ok := s.systems[id]
	if !ok {
		return "", false
	}
	return sys.hostRoot, true
}

var hostEvalRootPattern = regexp.MustCompile(`^HOST_EVAL\((.*)\)(.*)$`)

// resolveRootDir applies create-time rootDir macros: ${apiUserId},
// ${owner}, ${tenant}, and a leading HOST_EVAL($VAR) evaluated against the
// server's environment.
func (s *Server) resolveRootDir(rootDir, apiUser, owner string) (string, error) {
	rootDir = strings.ReplaceAll(rootDir, "${apiUserId}", apiUser)
	rootDir = strings.ReplaceAll(rootDir, "${owner}", owner)
	rootDir = strings.ReplaceAll(rootDir, "${tenant}", s.cfg.TenantID)
	if strings.HasPrefix(rootDir, "HOST_EVAL") {
		v, err := s.hostEval(rootDir)
		if err != nil {
			return "", err
		}
		rootDir = v
	}
	rootDir = path.Clean(rootDir)
	return rootDir, nil
}

func (s *Server) lookupSystem(id string) (*System, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sys, ok := s.systems[id]
	return sys, ok
}

func (s *Server) handleCreateSystem(w http.ResponseWriter, r *http.Request) {
	user := userFrom(r)
	var req reqPostSystem
	if err := readJSON(r, &req); err != nil {
		s.writeError(w, http.StatusBadRequest, "SYSAPI_JSON_ERROR Unable to parse request body: "+err.Error())
		return
	}
	sys, err := s.createSystem(user, &req)
	if err != nil {
		s.writeAPIError(w, err)
		return
	}
	s.writeSuccess(w, http.StatusCreated,
		fmt.Sprintf("SYSAPI_CREATED New system created. %s System: %s", s.authMsg(user), sys.ID),
		map[string]string{"url": requestURL(r) + "/" + sys.ID})
}

func (s *Server) writeAPIError(w http.ResponseWriter, err error) {
	if ae, ok := err.(*apiError); ok {
		if ae.code == http.StatusBadRequest || ae.code == http.StatusNotFound {
			s.writeMapped(w, ae.code, ae.msg)
		} else {
			s.writeError(w, ae.code, ae.msg)
		}
		return
	}
	s.writeError(w, http.StatusInternalServerError, err.Error())
}

func (s *Server) systemView(sys *System, user string) System {
	out := *sys
	if out.EffectiveUserID == "${apiUserId}" {
		out.EffectiveUserID = user
	}
	return out
}

func (s *Server) handleGetSystem(w http.ResponseWriter, r *http.Request) {
	user := userFrom(r)
	id := r.PathValue("id")
	sys, ok := s.lookupSystem(id)
	if !ok {
		s.writeMapped(w, http.StatusNotFound, fmt.Sprintf("SYSAPI_NOT_FOUND Record not found. %s System: %s", s.authMsg(user), id))
		return
	}
	s.writeSuccess(w, http.StatusOK, "TAPIS_FOUND System found: "+id, s.systemView(sys, user))
}

func (s *Server) handleListSystems(w http.ResponseWriter, r *http.Request) {
	user := userFrom(r)
	s.mu.Lock()
	ids := sortedKeys(s.systems)
	out := make([]System, 0, len(ids))
	for _, id := range ids {
		out = append(out, s.systemView(s.systems[id], user))
	}
	s.mu.Unlock()
	s.writeJava(w, http.StatusOK, "success", fmt.Sprintf("TAPIS_FOUND Systems found: %d systems", len(out)), out,
		map[string]any{"recordCount": len(out), "recordLimit": 100, "recordsSkipped": 0,
			"orderBy": nil, "startAfter": nil, "totalCount": -1})
}

// hasParentTraversal reports whether any "/"-separated segment is "..".
func hasParentTraversal(p string) bool {
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

// settlingKey reports whether the user's new key for the system cannot
// be used yet, counting the attempt.
func (s *Server) settlingKey(systemID, user string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := systemID + "/" + user
	if s.settling[k] <= 0 {
		return false
	}
	s.settling[k]--
	return true
}

func (s *Server) hasCredential(systemID, user string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.creds[systemID+"/"+user]
}

// handleCreateCredential is CredentialResource.createUserCredential for
// createTmsKeys=true (CredUtils.createCredentialForUser): the system must
// be LINUX with a dynamic effectiveUserId, and the new keys are verified
// with the system's defaultAuthnMethod, so a PKI_KEYS system fails the
// check and keeps no credential.
func (s *Server) handleCreateCredential(w http.ResponseWriter, r *http.Request) {
	user := userFrom(r)
	id, target := r.PathValue("id"), r.PathValue("user")
	sys, ok := s.lookupSystem(id)
	if !ok {
		s.writeMapped(w, http.StatusNotFound, fmt.Sprintf("SYSAPI_NOT_FOUND Record not found. %s System: %s", s.authMsg(user), id))
		return
	}
	if target != user {
		s.writeError(w, http.StatusForbidden, fmt.Sprintf("SYSAPI_UNAUTH Not authorized. %s System: %s User: %s", s.authMsg(user), id, target))
		return
	}
	if r.URL.Query().Get("createTmsKeys") != "true" {
		s.writeError(w, http.StatusBadRequest, "MINITAPIS_UNSUPPORTED only createTmsKeys=true credentials are supported")
		return
	}
	if sys.SystemType != "LINUX" || sys.EffectiveUserID != "${apiUserId}" {
		s.writeError(w, http.StatusBadRequest, fmt.Sprintf("SYSLIB_CRED_TMS_INVALID TMS keys need a LINUX system with a dynamic effectiveUserId. %s System: %s", s.authMsg(user), id))
		return
	}
	if sys.DefaultAuthnMethod != "TMS_KEYS" {
		s.writeError(w, http.StatusBadRequest, fmt.Sprintf("SYSAPI_CRED_VALID_FAIL Credential validation failed. %s System: %s User: %s AuthnMethod: %s Message: SYSLIB_CRED_NOT_FOUND Credential not found for operation.",
			s.authMsg(user), id, target, sys.DefaultAuthnMethod))
		return
	}
	for _, na := range s.cfg.NoAccount {
		if na == target || na == target+"@"+sys.Host {
			s.writeError(w, http.StatusBadRequest, fmt.Sprintf("SYSAPI_CRED_VALID_FAIL Credential validation failed. %s System: %s User: %s AuthnMethod: TMS_KEYS Message: TMS could not create keys: user %s has no account on host %s",
				s.authMsg(user), id, target, target, sys.Host))
			return
		}
	}
	s.mu.Lock()
	s.creds[id+"/"+target] = true
	s.settling[id+"/"+target] = s.cfg.NewKeySessionFailures
	s.mu.Unlock()
	s.writeSuccess(w, http.StatusOK, fmt.Sprintf("SYSAPI_CRED_UPDATED Credential updated. %s System: %s User: %s", s.authMsg(user), id, target), nil)
}
