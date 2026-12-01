package minitapis

import (
	"fmt"
	"regexp"
	"strings"
)

// The macro names Tapis defines (JobTemplateVariables). Each is exported to
// the job as an environment variable named "_tapis" + name.
const (
	mJobName                = "JobName"
	mJobUUID                = "JobUUID"
	mTenant                 = "Tenant"
	mJobOwner               = "JobOwner"
	mEffectiveUserID        = "EffectiveUserId"
	mAppID                  = "AppId"
	mAppVersion             = "AppVersion"
	mExecSystemID           = "ExecSystemId"
	mExecSystemExecDir      = "ExecSystemExecDir"
	mExecSystemInputDir     = "ExecSystemInputDir"
	mExecSystemOutputDir    = "ExecSystemOutputDir"
	mDynamicExecSystem      = "DynamicExecSystem"
	mJobWorkingDir          = "JobWorkingDir"
	mStdoutFilename         = "StdoutFilename"
	mStderrFilename         = "StderrFilename"
	mExecSystemLogicalQueue = "ExecSystemLogicalQueue"
	mExecSystemHPCQueue     = "ExecSystemHPCQueue"
	mArchiveSystemID        = "ArchiveSystemId"
	mArchiveSystemDir       = "ArchiveSystemDir"
	mArchiveOnAppError      = "ArchiveOnAppError"
	mArchiveMode            = "ArchiveMode"
	mNodes                  = "Nodes"
	mCoresPerNode           = "CoresPerNode"
	mMemoryMB               = "MemoryMB"
	mMaxMinutes             = "MaxMinutes"
	mSysRootDir             = "SysRootDir"
	mSysHost                = "SysHost"
	mSysBatchScheduler      = "SysBatchScheduler"
	mJobCreateTime          = "JobCreateTime"
	mJobCreateDate          = "JobCreateDate"
	mJobCreateTimestamp     = "JobCreateTimestamp"
)

// needsResolution is MacroResolver.needsResolution.
func needsResolution(text string) bool {
	return strings.HasPrefix(text, "HOST_EVAL") || strings.Contains(text, "${")
}

// replaceMacros is MacroResolver.replaceMacros: a single, non-recursive pass
// that leaves unknown or blank macros untouched and never evaluates HOST_EVAL.
func replaceMacros(text string, macros map[string]string) string {
	var b strings.Builder
	i := 0
	for i < len(text) {
		start := strings.Index(text[i:], "${")
		if start < 0 {
			b.WriteString(text[i:])
			break
		}
		start += i
		end := strings.Index(text[start:], "}")
		if end < 0 {
			b.WriteString(text[i:])
			break
		}
		end += start
		name := text[start+2 : end]
		if v := macros[name]; name != "" && strings.TrimSpace(v) != "" {
			b.WriteString(text[i:start])
			b.WriteString(v)
		} else {
			b.WriteString(text[i : end+1])
		}
		i = end + 1
	}
	return b.String()
}

// resolveMacros is MacroResolver.resolve: HOST_EVAL at the start of text is
// evaluated, then every macro is replaced recursively; unknown macros are
// errors.
func (s *Server) resolveMacros(text string, macros map[string]string) (string, error) {
	if strings.HasPrefix(text, "HOST_EVAL") {
		v, err := s.hostEval(text)
		if err != nil {
			return "", err
		}
		text = v
	}
	const maxIter = 100
	for i := 0; strings.Contains(text, "${"); i++ {
		if i >= maxIter {
			return "", fmt.Errorf("TAPIS_MACRO_TOO_COMPLEX Unable to resolve macro %q in %d substitution iterations.  Check for a cycle in the substituted values.", text, maxIter)
		}
		next, err := replaceFirstMacro(text, macros, nil)
		if err != nil {
			return "", err
		}
		text = next
	}
	return text, nil
}

func replaceFirstMacro(text string, macros map[string]string, seen []string) (string, error) {
	start := strings.Index(text, "${")
	if start < 0 {
		return text, nil
	}
	end := strings.Index(text[start:], "}")
	if end < 0 {
		return "", fmt.Errorf("TAPIS_MACRO_ILL_FORMED No closing brace (}) found in macro definition %q.", text)
	}
	end += start
	if start+2 >= end {
		return "", fmt.Errorf("TAPIS_MACRO_EMPTY No macro was specified between the opening ${ and closing } delimiters: %q.", text)
	}
	name := text[start+2 : end]
	for _, n := range seen {
		if n == name {
			return "", fmt.Errorf("TAPIS_MACRO_CYCLE_DETECTED Attempting to resolve macro %q in text %q leads to a cycle that includes the following sequence of macro names: %s.",
				name, text, strings.Join(seen, ", "))
		}
	}
	v := macros[name]
	if strings.TrimSpace(v) == "" {
		return "", fmt.Errorf("TAPIS_MACRO_MISSING_VALUE Cannot find value for macro %q during resolution of %q.", name, text)
	}
	v, err := replaceFirstMacro(v, macros, append(seen, name))
	if err != nil {
		return "", err
	}
	return text[:start] + v + text[end+1:], nil
}

var (
	hostEvalPattern = regexp.MustCompile(`^HOST_EVAL\((.*)\)(.*)$`)
	envVarPattern   = regexp.MustCompile(`^(\$?[a-zA-Z_][a-zA-Z0-9_]*)\s*(,\s*(\S+)\s*)?$`)
)

// hostEval evaluates a leading HOST_EVAL($VAR[, default]) against the
// server's environment (real Tapis runs "echo $VAR" over SSH on the system).
func (s *Server) hostEval(text string) (string, error) {
	m := hostEvalPattern.FindStringSubmatch(text)
	if m == nil {
		return "", fmt.Errorf("TAPIS_INVALID_HOST_EVAL Improper HOST_EVAL(envVariable) syntax--check for closing parenthesis: %s", text)
	}
	parms, suffix := strings.TrimSpace(m[1]), m[2]
	if parms == "" {
		return "", fmt.Errorf("TAPIS_NO_VARIABLE_IN_HOST_EVAL No variable specified in HOST_EVAL: %s", text)
	}
	vm := envVarPattern.FindStringSubmatch(parms)
	if vm == nil {
		return "", fmt.Errorf("TAPIS_INVALID_ENV_VAR_CHAR Invalid environment variable: %s", parms)
	}
	name := strings.TrimPrefix(vm[1], "$")
	def := vm[3]
	v, _ := s.cfg.LookupEnv(name)
	v = strings.TrimSpace(v)
	if v == "" {
		if def == "" {
			return "", fmt.Errorf("TAPIS_RESOLVE_HOST_EVAL_ERROR Unable to assign a value for variable \"$%s\" in expression: %s", name, text)
		}
		v = def
	}
	return v + suffix, nil
}
