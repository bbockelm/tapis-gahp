package minitapis

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"
)

// AppArgSpec is an app-defined argument (appArgs, containerArgs, schedulerOptions).
type AppArgSpec struct {
	Name        string          `json:"name"`
	Description *string         `json:"description"`
	InputMode   *string         `json:"inputMode"`
	Arg         *string         `json:"arg"`
	Notes       json.RawMessage `json:"notes"`
}

// AppFileInput is an app-defined file input.
type AppFileInput struct {
	Name           string          `json:"name"`
	Description    *string         `json:"description"`
	InputMode      *string         `json:"inputMode"`
	AutoMountLocal *bool           `json:"autoMountLocal"`
	EnvKey         *string         `json:"envKey"`
	SourceURL      *string         `json:"sourceUrl"`
	TargetPath     *string         `json:"targetPath"`
	Notes          json.RawMessage `json:"notes"`
}

// ArchiveFilter is the parameterSet.archiveFilter object.
type ArchiveFilter struct {
	Includes           []string `json:"includes"`
	Excludes           []string `json:"excludes"`
	IncludeLaunchFiles *bool    `json:"includeLaunchFiles"`
}

// LogConfig is the parameterSet.logConfig object.
type LogConfig struct {
	StdoutFilename string `json:"stdoutFilename"`
	StderrFilename string `json:"stderrFilename"`
}

// AppParameterSet is an app's jobAttributes.parameterSet.
type AppParameterSet struct {
	AppArgs          []AppArgSpec   `json:"appArgs"`
	ContainerArgs    []AppArgSpec   `json:"containerArgs"`
	SchedulerOptions []AppArgSpec   `json:"schedulerOptions"`
	EnvVariables     []KeyValuePair `json:"envVariables"`
	ArchiveFilter    *ArchiveFilter `json:"archiveFilter"`
	LogConfig        *LogConfig     `json:"logConfig"`
}

// JobAttributes is an app's jobAttributes object.
type JobAttributes struct {
	Description            *string           `json:"description"`
	DynamicExecSystem      *bool             `json:"dynamicExecSystem"`
	ExecSystemConstraints  []string          `json:"execSystemConstraints"`
	ExecSystemID           *string           `json:"execSystemId"`
	ExecSystemExecDir      *string           `json:"execSystemExecDir"`
	ExecSystemInputDir     *string           `json:"execSystemInputDir"`
	ExecSystemOutputDir    *string           `json:"execSystemOutputDir"`
	DtnSystemInputDir      *string           `json:"dtnSystemInputDir"`
	DtnSystemOutputDir     *string           `json:"dtnSystemOutputDir"`
	ExecSystemLogicalQueue *string           `json:"execSystemLogicalQueue"`
	ArchiveSystemID        *string           `json:"archiveSystemId"`
	ArchiveSystemDir       *string           `json:"archiveSystemDir"`
	ArchiveOnAppError      *bool             `json:"archiveOnAppError"`
	ArchiveMode            *string           `json:"archiveMode"`
	IsMpi                  *bool             `json:"isMpi"`
	MpiCmd                 *string           `json:"mpiCmd"`
	CmdPrefix              *string           `json:"cmdPrefix"`
	ParameterSet           *AppParameterSet  `json:"parameterSet"`
	FileInputs             []AppFileInput    `json:"fileInputs"`
	FileInputArrays        []json.RawMessage `json:"fileInputArrays"`
	NodeCount              *int              `json:"nodeCount"`
	CoresPerNode           *int              `json:"coresPerNode"`
	MemoryMB               *int              `json:"memoryMB"`
	MaxMinutes             *int              `json:"maxMinutes"`
	Subscriptions          []json.RawMessage `json:"subscriptions"`
	Tags                   []string          `json:"tags"`
}

// App is a Tapis application definition as returned by GET /v3/apps/{id}.
type App struct {
	Tenant           string          `json:"tenant"`
	ID               string          `json:"id"`
	Version          string          `json:"version"`
	Description      *string         `json:"description"`
	Owner            string          `json:"owner"`
	Enabled          bool            `json:"enabled"`
	VersionEnabled   bool            `json:"versionEnabled"`
	Locked           bool            `json:"locked"`
	Runtime          string          `json:"runtime"`
	RuntimeVersion   *string         `json:"runtimeVersion"`
	RuntimeOptions   []string        `json:"runtimeOptions"`
	ContainerImage   string          `json:"containerImage"`
	JobType          string          `json:"jobType"`
	MaxJobs          int             `json:"maxJobs"`
	MaxJobsPerUser   int             `json:"maxJobsPerUser"`
	StrictFileInputs bool            `json:"strictFileInputs"`
	JobAttributes    JobAttributes   `json:"jobAttributes"`
	Tags             []string        `json:"tags"`
	Notes            json.RawMessage `json:"notes"`
	UUID             string          `json:"uuid"`
	Deleted          bool            `json:"deleted"`
	Created          jtime           `json:"created"`
	Updated          jtime           `json:"updated"`
}

type reqPostApp struct {
	ID               *string         `json:"id"`
	Version          *string         `json:"version"`
	Description      *string         `json:"description"`
	Owner            *string         `json:"owner"`
	Enabled          *bool           `json:"enabled"`
	VersionEnabled   *bool           `json:"versionEnabled"`
	Locked           *bool           `json:"locked"`
	Runtime          *string         `json:"runtime"`
	RuntimeVersion   *string         `json:"runtimeVersion"`
	RuntimeOptions   []string        `json:"runtimeOptions"`
	ContainerImage   *string         `json:"containerImage"`
	JobType          *string         `json:"jobType"`
	MaxJobs          *int            `json:"maxJobs"`
	MaxJobsPerUser   *int            `json:"maxJobsPerUser"`
	StrictFileInputs *bool           `json:"strictFileInputs"`
	JobAttributes    *JobAttributes  `json:"jobAttributes"`
	Tags             []string        `json:"tags"`
	Notes            json.RawMessage `json:"notes"`
}

// weakURIPattern is TapisUtils._weakUriValidator.
var weakURIPattern = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9+.-]*://[^\x00-\x1f\x7f]+`)

// CreateAppJSON creates an app from a ReqPostApp JSON document as owner
// (seeding helper).
func (s *Server) CreateAppJSON(owner string, raw []byte) error {
	var req reqPostApp
	if err := json.Unmarshal(raw, &req); err != nil {
		return err
	}
	_, err := s.createApp(owner, &req)
	return err
}

func (s *Server) createApp(apiUser string, req *reqPostApp) (*App, error) {
	var missing []string
	if req.ID == nil || *req.ID == "" {
		missing = append(missing, "id")
	}
	if req.Version == nil || *req.Version == "" {
		missing = append(missing, "version")
	}
	if req.ContainerImage == nil || *req.ContainerImage == "" {
		missing = append(missing, "containerImage")
	}
	if len(missing) > 0 {
		return nil, badRequest("APPLIB_CREATE_MISSING_ATTR Missing required attribute. Attribute: %s", strings.Join(missing, ", "))
	}
	id, version := *req.ID, *req.Version
	runtime := "DOCKER"
	if req.Runtime != nil && *req.Runtime != "" {
		runtime = strings.ToUpper(*req.Runtime)
	}
	jobType := "FORK"
	if req.JobType != nil && *req.JobType != "" {
		jobType = strings.ToUpper(*req.JobType)
	}
	var errs []string
	if !idPattern.MatchString(id) {
		errs = append(errs, "APPLIB_INVALID_STR_ATTR Invalid attribute: id. Value: "+id)
	}
	switch runtime {
	case "DOCKER", "ZIP":
	case "SINGULARITY":
		ok := false
		for _, o := range req.RuntimeOptions {
			ok = ok || o == "SINGULARITY_RUN" || o == "SINGULARITY_START"
		}
		if !ok {
			errs = append(errs, "APPLIB_CONTAINERIZED_NOSINGOPT Runtime type SINGULARITY requires runtimeOptions to include SINGULARITY_START or SINGULARITY_RUN.")
		}
	default:
		errs = append(errs, "APPLIB_INVALID_STR_ATTR Invalid attribute: runtime. Value: "+runtime)
	}
	switch jobType {
	case "FORK", "BATCH":
	default:
		errs = append(errs, "APPLIB_INVALID_STR_ATTR Invalid attribute: jobType. Value: "+jobType)
	}
	img := *req.ContainerImage
	if runtime == "ZIP" && !strings.HasPrefix(img, "/") && !weakURIPattern.MatchString(img) {
		errs = append(errs, "APPLIB_INVALID_CONTAINERIZED_ZIP_IMAGE Invalid containerImage for runtime type of ZIP. Must be absolute path or valid sourceUrl. ContainerImage: "+img)
	}
	ja := JobAttributes{}
	if req.JobAttributes != nil {
		ja = *req.JobAttributes
	}
	if ja.ArchiveSystemID != nil && *ja.ArchiveSystemID != "" && (ja.ArchiveSystemDir == nil || *ja.ArchiveSystemDir == "") {
		errs = append(errs, "APPLIB_ARCHIVE_NODIR If archiveSystem is specified then archiveSystemDir must be specified.")
	}
	if ja.ArchiveMode != nil {
		switch *ja.ArchiveMode {
		case "ALWAYS", "SKIP_ON_FAIL", "NEVER":
		default:
			errs = append(errs, "APPLIB_INVALID_STR_ATTR Invalid attribute: archiveMode. Value: "+*ja.ArchiveMode)
		}
	}
	if ps := ja.ParameterSet; ps != nil {
		for _, a := range ps.ContainerArgs {
			arg := ""
			if a.Arg != nil {
				arg = *a.Arg
			}
			if runtime != "ZIP" && arg == "--tapis-zip-save" || runtime == "ZIP" && arg != "--tapis-zip-save" {
				errs = append(errs, fmt.Sprintf("APPLIB_CON_ARG_NOT_SUPPORTED For runtime %s the containerArg is not supported: %s", runtime, arg))
			}
		}
		for _, kv := range ps.EnvVariables {
			if strings.HasPrefix(kv.Key, "_tapis") || !envNamePattern.MatchString(kv.Key) {
				errs = append(errs, "APPLIB_ENV_VAR_INVALID Invalid env variable name: "+kv.Key)
			}
		}
		if lc := ps.LogConfig; lc != nil && (lc.StdoutFilename == "") != (lc.StderrFilename == "") {
			errs = append(errs, "APPLIB_INVALID_LOGCONFIG Both stdoutFilename and stderrFilename must be set.")
		}
	}
	if len(errs) > 0 {
		return nil, badRequest("APPLIB_CREATE_INVALID_ERRORLIST Unable to create/update app due to invalid input. Please correct following errors before re-trying. %s App: %s\n  %s",
			s.authMsg(apiUser), id, strings.Join(errs, "\n  "))
	}

	// Defaults as applied by the Apps service.
	def := func(p **int, v int) {
		if *p == nil {
			*p = &v
		}
	}
	def(&ja.NodeCount, 1)
	def(&ja.CoresPerNode, 1)
	def(&ja.MemoryMB, 100)
	def(&ja.MaxMinutes, 10)
	if ja.ArchiveOnAppError == nil {
		t := true
		ja.ArchiveOnAppError = &t
	}
	if ja.ArchiveMode == nil {
		ja.ArchiveMode = strPtr("ALWAYS")
	}
	if ja.DynamicExecSystem == nil {
		f := false
		ja.DynamicExecSystem = &f
	}
	if ja.IsMpi == nil {
		f := false
		ja.IsMpi = &f
	}
	if ja.ParameterSet == nil {
		ja.ParameterSet = &AppParameterSet{}
	}
	if ja.Tags == nil {
		ja.Tags = []string{}
	}
	if ja.FileInputs == nil {
		ja.FileInputs = []AppFileInput{}
	}

	owner := apiUser
	if req.Owner != nil && *req.Owner != "" {
		owner = strings.ReplaceAll(*req.Owner, "${apiUserId}", apiUser)
	}
	now := jtime(time.Now().UTC())
	app := &App{
		Tenant:           s.cfg.TenantID,
		ID:               id,
		Version:          version,
		Description:      req.Description,
		Owner:            owner,
		Enabled:          req.Enabled == nil || *req.Enabled,
		VersionEnabled:   req.VersionEnabled == nil || *req.VersionEnabled,
		Locked:           req.Locked != nil && *req.Locked,
		Runtime:          runtime,
		RuntimeVersion:   req.RuntimeVersion,
		RuntimeOptions:   req.RuntimeOptions,
		ContainerImage:   img,
		JobType:          jobType,
		MaxJobs:          -1,
		MaxJobsPerUser:   -1,
		StrictFileInputs: req.StrictFileInputs != nil && *req.StrictFileInputs,
		JobAttributes:    ja,
		Tags:             req.Tags,
		Notes:            req.Notes,
		UUID:             newUUID(),
		Created:          now,
		Updated:          now,
	}
	if req.MaxJobs != nil {
		app.MaxJobs = *req.MaxJobs
	}
	if req.MaxJobsPerUser != nil {
		app.MaxJobsPerUser = *req.MaxJobsPerUser
	}
	if app.Tags == nil {
		app.Tags = []string{}
	}
	if app.RuntimeOptions == nil {
		app.RuntimeOptions = []string{}
	}
	if len(app.Notes) == 0 || string(app.Notes) == "null" {
		app.Notes = json.RawMessage("{}")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range s.apps[id] {
		if a.Version == version {
			return nil, &apiError{http.StatusConflict, fmt.Sprintf("APPAPI_APP_EXISTS App already exists. %s App Id: %s Version: %s", s.authMsg(apiUser), id, version)}
		}
	}
	s.apps[id] = append(s.apps[id], app)
	s.log.Info("app created", "id", id, "version", version, "runtime", runtime, "jobType", jobType)
	return app, nil
}

var envNamePattern = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// lookupApp finds an app version; version "" means the most recently created.
func (s *Server) lookupApp(id, version string) (*App, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// A deleted app is not found, as in Tapis, until it is undeleted.
	var found *App
	for _, a := range s.apps[id] {
		if !a.Deleted && (version == "" || a.Version == version) {
			found = a
		}
	}
	return found, found != nil
}

// handleSetDeleted is POST /v3/apps/{id}/delete or /undelete: every
// version of the app, as AppsServiceImpl.deleteApp and undeleteApp.
func (s *Server) handleSetDeleted(deleted bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, user := r.PathValue("id"), userFrom(r)
		s.mu.Lock()
		versions := s.apps[id]
		for _, a := range versions {
			a.Deleted = deleted
		}
		s.mu.Unlock()
		if len(versions) == 0 {
			s.writeMapped(w, http.StatusNotFound, fmt.Sprintf("APPAPI_NOT_FOUND Record not found. %s App: %s", s.authMsg(user), id))
			return
		}
		s.writeJava(w, http.StatusOK, "success", fmt.Sprintf("TAPIS_UPDATED App updated. App: %s", id), map[string]any{"changes": 1}, nil)
	}
}

func (s *Server) handleCreateApp(w http.ResponseWriter, r *http.Request) {
	user := userFrom(r)
	var req reqPostApp
	if err := readJSON(r, &req); err != nil {
		s.writeError(w, http.StatusBadRequest, "APPAPI_JSON_ERROR Unable to parse request body: "+err.Error())
		return
	}
	app, err := s.createApp(user, &req)
	if err != nil {
		s.writeAPIError(w, err)
		return
	}
	s.writeSuccess(w, http.StatusCreated,
		fmt.Sprintf("APPAPI_CREATED New app created. %s App: %s", s.authMsg(user), app.ID),
		map[string]string{"url": requestURL(r) + "/" + app.ID})
}

func (s *Server) handleGetApp(w http.ResponseWriter, r *http.Request) {
	user := userFrom(r)
	id, version := r.PathValue("id"), r.PathValue("version")
	app, ok := s.lookupApp(id, version)
	if !ok {
		name := id
		if version != "" {
			name = id + "/" + version
		}
		s.writeMapped(w, http.StatusNotFound, fmt.Sprintf("APPAPI_NOT_FOUND Record not found. %s App: %s", s.authMsg(user), name))
		return
	}
	s.writeSuccess(w, http.StatusOK, "TAPIS_FOUND App found: "+id, app)
}
