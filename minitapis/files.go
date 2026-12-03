package minitapis

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"os"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// FileInfo is the Files service listing entry. Field order follows the Java
// class (Gson emits declared order).
type FileInfo struct {
	LastModified      string  `json:"lastModified"`
	Name              string  `json:"name"`
	Path              string  `json:"path"`
	Size              int64   `json:"size"`
	MimeType          *string `json:"mimeType"`
	Type              string  `json:"type"`
	Owner             string  `json:"owner"`
	Group             string  `json:"group"`
	NativePermissions string  `json:"nativePermissions"`
	URL               string  `json:"url"`
}

var (
	leadingDotSlashes = regexp.MustCompile(`^(\.*/)+`)
	onlyDots          = regexp.MustCompile(`^\.+$`)
)

// tapisRelPath reproduces PathUtils.getRelativePath: strip leading and
// trailing slashes, normalize, then drop any leading "../" segments so the
// result can never climb above rootDir. A leading "/" is therefore still
// relative to rootDir. The result never starts with "/"; "" means rootDir.
func tapisRelPath(p string) string {
	if strings.TrimSpace(p) == "" || p == "/" {
		return ""
	}
	p = strings.Trim(p, "/")
	if p == "" {
		return ""
	}
	p = path.Clean(p)
	p = leadingDotSlashes.ReplaceAllString(p, "")
	p = onlyDots.ReplaceAllString(p, "")
	return p
}

// rootName converts a rootDir-relative path to an os.Root name.
func rootName(rel string) string {
	if rel == "" {
		return "."
	}
	return rel
}

// openRoot opens a traversal-resistant handle on a system's rootDir.
// os.Root refuses any path (including via symlinks) that resolves outside
// of the root, which is how the mock prevents path escape.
func openRoot(sys *System) (*os.Root, error) {
	return os.OpenRoot(sys.hostRoot)
}

func isEscape(err error) bool {
	return err != nil && strings.Contains(err.Error(), "escapes")
}

// mkdirAllInRoot is root.MkdirAll, but reports a final component that is a
// symlink leading outside the root as an escape. Some Go releases report
// "file exists" for it instead.
func mkdirAllInRoot(root *os.Root, dir string) error {
	err := root.MkdirAll(dir, 0o755)
	if errors.Is(err, fs.ErrExist) {
		if _, serr := root.Stat(dir); isEscape(serr) {
			return serr
		}
	}
	return err
}

// tapisURL is PathUtils.getTapisUrlFromPath.
func tapisURL(systemID, p string) string {
	u := systemID + "/" + p
	u = strings.ReplaceAll(u, "//", "/")
	return "tapis://" + u
}

func permString(m fs.FileMode) string {
	const rwx = "rwxrwxrwx"
	b := []byte("---------")
	for i := 0; i < 9; i++ {
		if m&(1<<uint(8-i)) != 0 {
			b[i] = rwx[i]
		}
	}
	return string(b)
}

func fileType(m fs.FileMode) string {
	switch {
	case m&fs.ModeSymlink != 0:
		return "symbolic_link"
	case m.IsDir():
		return "dir"
	case m.IsRegular():
		return "file"
	default:
		return "other"
	}
}

func mimeFor(name string) *string {
	ext := path.Ext(name)
	if ext == "" {
		return nil
	}
	t := mime.TypeByExtension(ext)
	if t == "" {
		return nil
	}
	if i := strings.Index(t, ";"); i >= 0 {
		t = strings.TrimSpace(t[:i])
	}
	return &t
}

func makeFileInfo(systemID, p, name string, fi fs.FileInfo) FileInfo {
	out := FileInfo{
		LastModified:      formatInstant(fi.ModTime().Truncate(time.Second)),
		Name:              name,
		Path:              p,
		Size:              fi.Size(),
		MimeType:          mimeFor(name),
		Type:              fileType(fi.Mode()),
		NativePermissions: permString(fi.Mode().Perm()),
		URL:               tapisURL(systemID, p),
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		out.Owner = strconv.FormatUint(uint64(st.Uid), 10)
		out.Group = strconv.FormatUint(uint64(st.Gid), 10)
	}
	return out
}

// listPath lists rel on sys like SSHDataClient.ls: a directory yields its
// entries (sorted case-insensitively by name), a file yields itself.
// recurse descends into subdirectories (not following symlinks, max depth 20).
func listPath(root *os.Root, systemID, rel string, recurse bool) ([]FileInfo, error) {
	fi, err := root.Stat(rootName(rel))
	if err != nil {
		return nil, err
	}
	if !fi.IsDir() {
		return []FileInfo{makeFileInfo(systemID, rel, path.Base("/"+rel), fi)}, nil
	}
	var out []FileInfo
	var walk func(dir string, depth int) error
	walk = func(dir string, depth int) error {
		f, err := root.Open(rootName(dir))
		if err != nil {
			return err
		}
		ents, err := f.ReadDir(-1)
		f.Close()
		if err != nil {
			return err
		}
		sort.Slice(ents, func(i, j int) bool {
			return strings.ToLower(ents[i].Name()) < strings.ToLower(ents[j].Name())
		})
		var subdirs []string
		for _, e := range ents {
			info, err := e.Info()
			if err != nil {
				continue
			}
			p := path.Join(dir, e.Name())
			out = append(out, makeFileInfo(systemID, p, e.Name(), info))
			if recurse && e.IsDir() && depth < 20 {
				subdirs = append(subdirs, p)
			}
		}
		for _, d := range subdirs {
			if err := walk(d, depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(rel, 1); err != nil {
		return nil, err
	}
	if out == nil {
		out = []FileInfo{}
	}
	return out, nil
}

// globToRegexp converts a java.nio "glob:" pattern to a regexp.
func globToRegexp(glob string) (*regexp.Regexp, error) {
	var b strings.Builder
	b.WriteString("^")
	inClass := false
	for i := 0; i < len(glob); i++ {
		c := glob[i]
		switch {
		case inClass:
			if c == ']' {
				inClass = false
			}
			b.WriteByte(c)
		case c == '*':
			if i+1 < len(glob) && glob[i+1] == '*' {
				b.WriteString(".*")
				i++
			} else {
				b.WriteString("[^/]*")
			}
		case c == '?':
			b.WriteString("[^/]")
		case c == '[':
			inClass = true
			b.WriteByte('[')
			if i+1 < len(glob) && glob[i+1] == '!' {
				b.WriteByte('^')
				i++
			}
		case c == '{':
			b.WriteString("(?:")
		case c == '}':
			b.WriteString(")")
		case c == ',':
			b.WriteString("|")
		case c == '\\' && i+1 < len(glob):
			i++
			b.WriteString(regexp.QuoteMeta(string(glob[i])))
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteString("$")
	return regexp.Compile(b.String())
}

func (s *Server) filesSystem(w http.ResponseWriter, r *http.Request) (*System, bool) {
	id := r.PathValue("sys")
	sys, ok := s.lookupSystem(id)
	if !ok {
		s.writeMapped(w, http.StatusNotFound, fmt.Sprintf("FILES_SYS_NOTFOUND System not found. OboTenant: %s OboUser: %s System: %s",
			s.cfg.TenantID, userFrom(r), id))
		return nil, false
	}
	if s.cfg.RequireCredentials && !s.hasCredential(sys.ID, userFrom(r)) {
		s.writeError(w, http.StatusUnauthorized, fmt.Sprintf("SSH_POOL_MISSING_CREDENTIALS Missing credentials Tenant: %s, Host: %s, Port: 22, EffectiveUserId: %s, AuthnMethod: %s",
			s.cfg.TenantID, sys.Host, userFrom(r), sys.DefaultAuthnMethod))
		return nil, false
	}
	if s.settlingKey(sys.ID, userFrom(r)) {
		s.writeError(w, http.StatusInternalServerError, fmt.Sprintf("FILES_OPSC_ERR Operations error. Error: SSH_POOL_UNABLE_TO_ESTABLISH_SESSION Unable to establish session. Tenant: %s, Host: %s, Port: 22, EffectiveUserId: %s, AuthnMethod: TMS_KEYS",
			s.cfg.TenantID, sys.Host, userFrom(r)))
		return nil, false
	}
	return sys, true
}

func (s *Server) filesOK(w http.ResponseWriter, r *http.Request, op, sysID, p string, result any) {
	msg := fmt.Sprintf("FAPI_OP_COMPLETE Operation completed. %s Operation: %s System: %s Path: %s",
		s.authMsg(userFrom(r)), op, sysID, p)
	s.writeJava(w, http.StatusOK, "success", msg, result, map[string]any{})
}

// filesFail maps a filesystem error to the response the Files service sends.
func (s *Server) filesFail(w http.ResponseWriter, r *http.Request, sys *System, op, p string, err error) {
	user := userFrom(r)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		s.writeMapped(w, http.StatusNotFound, fmt.Sprintf("FILES_CLIENT_SSH_NOT_FOUND Path not found. OboTenant: %s OboUser: %s System: %s EffectiveUser: %s Host: %s RootDir: %s Path: %s",
			s.cfg.TenantID, user, sys.ID, user, sys.Host, sys.RootDir, p))
	case isEscape(err):
		s.writeMapped(w, http.StatusBadRequest, fmt.Sprintf("FILES_PATH_ESCAPE Path resolves outside of the system rootDir. OboTenant: %s OboUser: %s Operation: %s System: %s Path: %s",
			s.cfg.TenantID, user, op, sys.ID, p))
	default:
		s.writeMapped(w, http.StatusInternalServerError, fmt.Sprintf("FILES_CLIENT_SSH_OP_ERR1 Error during operation. OboTenant: %s OboUser: %s Operation: %s System: %s EffectiveUser: %s Host: %s Path: %s Error: %v",
			s.cfg.TenantID, user, op, sys.ID, user, sys.Host, p, err))
	}
}

func queryInt(r *http.Request, name string, def int) (int, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	return strconv.Atoi(v)
}

func queryBool(r *http.Request, name string) bool {
	b, _ := strconv.ParseBool(r.URL.Query().Get(name))
	return b
}

// GET /v3/files/ops/{sys}/{path}
func (s *Server) handleFilesList(w http.ResponseWriter, r *http.Request) {
	sys, ok := s.filesSystem(w, r)
	if !ok {
		return
	}
	limit, err1 := queryInt(r, "limit", 1000)
	offset, err2 := queryInt(r, "offset", 0)
	if err1 != nil || err2 != nil || limit > 1000 || offset < 0 {
		s.writeError(w, http.StatusBadRequest, "FAPI_INVALID_PARAMETER limit must be <= 1000 and offset >= 0")
		return
	}
	p := r.PathValue("path")
	rel := tapisRelPath(p)
	root, err := openRoot(sys)
	if err != nil {
		s.filesFail(w, r, sys, "ls", p, err)
		return
	}
	defer root.Close()
	list, err := listPath(root, sys.ID, rel, queryBool(r, "recurse"))
	if err != nil {
		s.filesFail(w, r, sys, "ls", p, err)
		return
	}
	if pat := r.URL.Query().Get("pattern"); pat != "" {
		var re *regexp.Regexp
		if strings.HasPrefix(strings.ToLower(pat), "regex:") {
			re, err = regexp.Compile("^(?:" + pat[len("regex:"):] + ")$")
		} else {
			re, err = globToRegexp(pat)
		}
		if err != nil {
			s.writeError(w, http.StatusBadRequest, "FAPI_INVALID_PATTERN "+err.Error())
			return
		}
		filtered := []FileInfo{}
		for _, f := range list {
			if re.MatchString(f.Name) {
				filtered = append(filtered, f)
			}
		}
		list = filtered
	}
	list = page(list, offset, limit)
	s.filesOK(w, r, "listFiles", sys.ID, p, list)
}

func page[T any](list []T, offset, limit int) []T {
	if offset >= len(list) {
		return []T{}
	}
	list = list[offset:]
	if limit >= 0 && limit < len(list) {
		list = list[:limit]
	}
	return list
}

// POST /v3/files/ops/{sys}/{path}: multipart upload, or mkdir when the
// path is empty and the body is JSON.
func (s *Server) handleFilesPost(w http.ResponseWriter, r *http.Request) {
	ct, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if r.PathValue("path") == "" && ct != "multipart/form-data" {
		s.handleFilesMkdir(w, r)
		return
	}
	sys, ok := s.filesSystem(w, r)
	if !ok {
		return
	}
	p := r.PathValue("path")
	rel := tapisRelPath(p)
	if rel == "" {
		s.writeMapped(w, http.StatusBadRequest, "FILES_UPLOAD_NOPATH A destination file path is required for upload.")
		return
	}
	if ct != "multipart/form-data" {
		s.writeError(w, http.StatusUnsupportedMediaType, "HTTP 415 Unsupported Media Type")
		return
	}
	mr, err := r.MultipartReader()
	if err != nil {
		s.writeError(w, http.StatusBadRequest, "FAPI_UPLOAD_ERR "+err.Error())
		return
	}
	root, err := openRoot(sys)
	if err != nil {
		s.filesFail(w, r, sys, "upload", p, err)
		return
	}
	defer root.Close()
	found := false
	for {
		part, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			s.writeError(w, http.StatusBadRequest, "FAPI_UPLOAD_ERR "+err.Error())
			return
		}
		if part.FormName() != "file" {
			part.Close()
			continue
		}
		found = true
		if err := writeFileInRoot(root, rel, part, 0o644); err != nil {
			part.Close()
			s.filesFail(w, r, sys, "upload", p, err)
			return
		}
		part.Close()
		break
	}
	if !found {
		s.writeError(w, http.StatusBadRequest, "FAPI_UPLOAD_NOFILE Multipart form field \"file\" is required.")
		return
	}
	s.log.Info("file uploaded", "system", sys.ID, "path", rel, "user", userFrom(r))
	s.filesOK(w, r, "upload", sys.ID, p, nil)
}

// writeFileInRoot creates parent directories and writes rel from src.
func writeFileInRoot(root *os.Root, rel string, src io.Reader, mode fs.FileMode) error {
	if dir := path.Dir(rel); dir != "." {
		if err := mkdirAllInRoot(root, dir); err != nil {
			return err
		}
	}
	if fi, err := root.Lstat(rel); err == nil && fi.IsDir() {
		return fmt.Errorf("destination %s is a directory", rel)
	}
	f, err := root.OpenFile(rel, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, src); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// PutFile writes data at path on a system, creating parents (seeding helper).
func (s *Server) PutFile(systemID, p string, data []byte, mode fs.FileMode) error {
	sys, ok := s.lookupSystem(systemID)
	if !ok {
		return fmt.Errorf("minitapis: no system %q", systemID)
	}
	rel := tapisRelPath(p)
	if rel == "" {
		return errors.New("minitapis: empty path")
	}
	root, err := openRoot(sys)
	if err != nil {
		return err
	}
	defer root.Close()
	if mode == 0 {
		mode = 0o644
	}
	if err := writeFileInRoot(root, rel, strings.NewReader(string(data)), mode); err != nil {
		return err
	}
	return root.Chmod(rel, mode)
}

// DeleteFile removes one file from a system (test helper).
func (s *Server) DeleteFile(systemID, p string) error {
	sys, ok := s.lookupSystem(systemID)
	if !ok {
		return fmt.Errorf("minitapis: no system %q", systemID)
	}
	root, err := openRoot(sys)
	if err != nil {
		return err
	}
	defer root.Close()
	return root.Remove(tapisRelPath(p))
}

// POST /v3/files/ops/{sys} {"path": "a/b/c"}
func (s *Server) handleFilesMkdir(w http.ResponseWriter, r *http.Request) {
	sys, ok := s.filesSystem(w, r)
	if !ok {
		return
	}
	var req struct {
		Path *string `json:"path"`
	}
	if err := readJSON(r, &req); err != nil {
		s.writeError(w, http.StatusBadRequest, "FAPI_JSON_ERROR "+err.Error())
		return
	}
	// Bean validation on MkdirRequest: @NotBlank and @Pattern("^(?!.*\\.\\.).*").
	if req.Path == nil || strings.TrimSpace(*req.Path) == "" {
		s.writeError(w, http.StatusBadRequest, "mkdir.mkdirRequest.path: must not be blank")
		return
	}
	if strings.Contains(*req.Path, "..") {
		s.writeError(w, http.StatusBadRequest, `mkdir.mkdirRequest.path: must match "^(?!.*\.\.).*"`)
		return
	}
	rel := tapisRelPath(*req.Path)
	root, err := openRoot(sys)
	if err != nil {
		s.filesFail(w, r, sys, "mkdir", *req.Path, err)
		return
	}
	defer root.Close()
	if rel != "" {
		if err := mkdirAllInRoot(root, rel); err != nil {
			s.filesFail(w, r, sys, "mkdir", *req.Path, err)
			return
		}
	}
	s.filesOK(w, r, "mkdir", sys.ID, *req.Path, nil)
}

// POST /v3/files/utils/linux/{sys}/{path} {"operation": "CHMOD", "argument": "700"}
//
// NativeLinuxOpRequest has exactly these two fields; Tapis rejects any
// other (e.g. "recursive") with Jackson's unknown-field error. Only CHMOD
// is implemented here.
func (s *Server) handleFilesLinuxOp(w http.ResponseWriter, r *http.Request) {
	sys, ok := s.filesSystem(w, r)
	if !ok {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		s.writeError(w, http.StatusBadRequest, "FAPI_JSON_ERROR "+err.Error())
		return
	}
	var req struct {
		Operation string `json:"operation"`
		Argument  string `json:"argument"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, "Unrecognized field or bad JSON (class edu.utexas.tacc.tapis.files.api.models.NativeLinuxOpRequest): "+err.Error())
		return
	}
	p := r.PathValue("path")
	if req.Operation != "CHMOD" {
		s.writeError(w, http.StatusBadRequest, "minitapis: only CHMOD is implemented")
		return
	}
	mode, err := strconv.ParseUint(req.Argument, 8, 32)
	if err != nil || mode > 0o7777 {
		s.writeError(w, http.StatusBadRequest, "FILES_LINUXOP_ERR invalid permissions: "+req.Argument)
		return
	}
	root, err := openRoot(sys)
	if err != nil {
		s.filesFail(w, r, sys, "linuxOp", p, err)
		return
	}
	defer root.Close()
	if err := root.Chmod(tapisRelPath(p), fs.FileMode(mode)); err != nil {
		s.filesFail(w, r, sys, "linuxOp", p, err)
		return
	}
	msg := fmt.Sprintf("FAPI_LINUX_OP_DONE Linux operation complete. %s Operation: CHMOD System: %s Path: %s",
		s.authMsg(userFrom(r)), sys.ID, p)
	s.writeJava(w, http.StatusOK, "success", msg, map[string]any{
		"command":  fmt.Sprintf("chmod '%s' '%s'", req.Argument, p),
		"exitCode": 0, "stdOut": "", "stdErr": "",
	}, map[string]any{})
}

// DELETE /v3/files/ops/{sys}/{path}: recursive.
func (s *Server) handleFilesDelete(w http.ResponseWriter, r *http.Request) {
	sys, ok := s.filesSystem(w, r)
	if !ok {
		return
	}
	p := r.PathValue("path")
	rel := tapisRelPath(p)
	root, err := openRoot(sys)
	if err != nil {
		s.filesFail(w, r, sys, "delete", p, err)
		return
	}
	defer root.Close()
	if _, err := root.Lstat(rootName(rel)); err != nil {
		s.filesFail(w, r, sys, "delete", p, err)
		return
	}
	if rel == "" {
		// Deleting the rootDir removes its contents but keeps the root.
		f, err := root.Open(".")
		if err == nil {
			ents, _ := f.ReadDir(-1)
			f.Close()
			for _, e := range ents {
				if err := root.RemoveAll(e.Name()); err != nil {
					s.filesFail(w, r, sys, "delete", p, err)
					return
				}
			}
		}
	} else if err := root.RemoveAll(rel); err != nil {
		s.filesFail(w, r, sys, "delete", p, err)
		return
	}
	s.filesOK(w, r, "delete", sys.ID, p, nil)
}

// GET /v3/files/content/{sys}/{path}: raw bytes, or a zip for directories
// and zip=true.
func (s *Server) handleFilesContent(w http.ResponseWriter, r *http.Request) {
	sys, ok := s.filesSystem(w, r)
	if !ok {
		return
	}
	p := r.PathValue("path")
	rel := tapisRelPath(p)
	root, err := openRoot(sys)
	if err != nil {
		s.filesFail(w, r, sys, "getContent", p, err)
		return
	}
	defer root.Close()
	fi, err := root.Stat(rootName(rel))
	if err != nil {
		s.filesFail(w, r, sys, "getContent", p, err)
		return
	}
	if fi.IsDir() || queryBool(r, "zip") {
		name := path.Base("/" + rel)
		if rel == "" {
			name = sys.ID
		}
		w.Header().Set("Content-Type", "application/zip")
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%s.zip", name))
		w.WriteHeader(http.StatusOK)
		if err := zipTree(w, root, rel); err != nil {
			s.log.Warn("zip stream failed", "system", sys.ID, "path", rel, "err", err)
		}
		return
	}
	serveRootFile(w, root, rel, fi)
}

func serveRootFile(w http.ResponseWriter, root *os.Root, rel string, fi fs.FileInfo) {
	f, err := root.Open(rel)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer f.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%s", path.Base(rel)))
	w.Header().Set("Content-Length", strconv.FormatInt(fi.Size(), 10))
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, f)
}

// zipTree writes rel (a file or directory) as a zip archive. Entry names are
// relative to rel's parent so the archive contains a single top-level item.
func zipTree(w io.Writer, root *os.Root, rel string) error {
	zw := zip.NewWriter(w)
	fsys := root.FS()
	base := path.Dir(rel)
	if rel == "" {
		base = ""
	}
	err := fs.WalkDir(fsys, rootName(rel), func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := p
		if base != "" && base != "." {
			name = strings.TrimPrefix(p, base+"/")
		}
		if name == "." {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if d.IsDir() {
			hdr, _ := zip.FileInfoHeader(info)
			hdr.Name = name + "/"
			_, err := zw.CreateHeader(hdr)
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		hdr, _ := zip.FileInfoHeader(info)
		hdr.Name = name
		hdr.Method = zip.Deflate
		zf, err := zw.CreateHeader(hdr)
		if err != nil {
			return err
		}
		f, err := fsys.Open(p)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.Copy(zf, f)
		return err
	})
	if cerr := zw.Close(); err == nil {
		err = cerr
	}
	return err
}
