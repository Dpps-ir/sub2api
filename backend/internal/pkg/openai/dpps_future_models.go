package openai

import (
	"errors"
	"regexp"
	"strconv"
	"strings"
)

var (
	dppsFutureGPTPattern        = regexp.MustCompile(`^gpt-(\d+)(?:\.(\d+))?(?:-([a-z0-9-]+))?$`)
	dppsFutureGPTPrefixRE       = regexp.MustCompile(`^gpt-(\d+)(?:\.(\d+))?(?:$|([-\.].*))$`)
	dppsMalformedFutureGPTVerRE = regexp.MustCompile(`^gpt-([0-9]+)(?:\.([0-9]+))?([a-z0-9._-]*)$`)
	dppsDateSuffixRE            = regexp.MustCompile(`^-\d{4}-\d{2}-\d{2}$`)
	dppsDateExactRE             = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)
)

func dppsRawGPTLockedToken(canonical string) string {
	tokens := strings.FieldsFunc(canonical, func(r rune) bool {
		return r == '-' || r == '.' || r == '_'
	})
	if len(tokens) < 2 || tokens[0] != "gpt" {
		return ""
	}
	for _, tok := range tokens[1:] {
		if tok == "ultra" || tok == "persistent" {
			return tok
		}
	}
	return ""
}

func dppsIsMalformedFutureGPTVersion(canonical string) bool {
	if !strings.HasPrefix(canonical, "gpt-") {
		return false
	}
	mm := dppsMalformedFutureGPTVerRE.FindStringSubmatch(canonical)
	if mm == nil {
		return false
	}
	majTrim := strings.TrimLeft(mm[1], "0")
	if majTrim == "" {
		majTrim = "0"
	}
	if len(majTrim) > 9 {
		return true
	}
	maj, err := strconv.Atoi(majTrim)
	if err != nil || maj < 6 {
		return false
	}
	if strings.HasSuffix(canonical, "-") || strings.HasSuffix(canonical, ".") || strings.HasSuffix(canonical, "_") {
		return true
	}
	if strings.Contains(canonical, "__") || strings.Contains(canonical, "_-") || strings.Contains(canonical, "-_") || strings.Contains(canonical, "--") {
		return true
	}
	if mm[2] != "" {
		minTrim := strings.TrimLeft(mm[2], "0")
		if minTrim == "" {
			minTrim = "0"
		}
		if len(minTrim) > 9 {
			return true
		}
		if _, err := strconv.Atoi(minTrim); err != nil {
			return true
		}
	}
	return mm[3] != "" && mm[3][0] != '-' && mm[3][0] != '_'
}

var dppsFutureEffortSuffixes = []string{
	"openai-compact",
	"none",
	"minimal",
	"low",
	"medium",
	"high",
	"xhigh",
	"max",
}

var dppsFutureLockedEffortSuffixes = []string{
	"ultra",
	"persistent",
}

func dppsIsApprovedGPT60SolSpelling(canonical string) bool {
	if canonical == "gpt-6-sol" {
		return true
	}
	suffix, ok := strings.CutPrefix(canonical, "gpt-6-sol-")
	if !ok {
		return false
	}
	switch suffix {
	case "none", "low", "medium", "high", "xhigh", "max", "openai-compact":
		return true
	default:
		return false
	}
}

func dppsRestrictedEffortDisallowed(info dppsFutureRawInfo, canonical, effort string) bool {
	eff := strings.ToLower(strings.TrimSpace(effort))
	if eff != "none" && eff != "minimal" {
		return false
	}
	if !info.isGPT6Plus && !info.isFutureGPT6Plus {
		return false
	}
	if info.isFutureGPT6Plus {
		return info.hasRestrictedFamily || info.family == "astra" || info.family == "sol"
	}
	if IsGPT61TerraModelSpelling(canonical) || (info.majorNum == 6 && info.minorNum == 1 && info.family == "terra") {
		return eff == "minimal"
	}
	if GPT62ModelID(canonical) != "" || (info.majorNum == 6 && info.minorNum == 2) {
		return true
	}
	if !info.hasAstra && !info.hasSol {
		return false
	}
	if dppsIsApprovedGPT60SolSpelling(canonical) {
		return false
	}
	return true
}

func dppsKnownFamilyFromBase(base string) string {
	found := ""
	for _, part := range strings.Split(base, "-") {
		switch part {
		case "luna", "terra", "sol", "astra":
			if found != "" && found != part {
				return ""
			}
			found = part
		}
	}
	return found
}

type dppsFutureRawInfo struct {
	base                       string
	family                     string
	rawSuffix                  string
	effortSuffix               string
	lockedSuffix               string
	disallowedEff              string
	majorNum                   int
	minorNum                   int
	isGPT6Plus                 bool
	isFutureGPT6Plus           bool
	isLocked                   bool
	invalid                    bool
	sawDisallowedEff           bool
	hasRestrictedFamily        bool
	hasAstra                   bool
	hasSol                     bool
	hasNone                    bool
	hasMinimal                 bool
	isKnownLegacy              bool
	legacyRestrictedDisallowed bool
	ambiguousFamily            bool
	ok                         bool
}

func dppsInspectFutureGPT6PlusRawOnce(canonical string) dppsFutureRawInfo {
	m := dppsFutureGPTPrefixRE.FindStringSubmatch(canonical)
	if m == nil {
		if locked := dppsRawGPTLockedToken(canonical); locked != "" {
			return dppsFutureRawInfo{isGPT6Plus: true, isFutureGPT6Plus: true, isLocked: true, lockedSuffix: locked, invalid: true}
		}
		if dppsIsMalformedFutureGPTVersion(canonical) {
			return dppsFutureRawInfo{isGPT6Plus: true, isFutureGPT6Plus: true, invalid: true}
		}
		return dppsFutureRawInfo{}
	}
	majTrim := strings.TrimLeft(m[1], "0")
	if majTrim == "" {
		majTrim = "0"
	}
	minTrim := strings.TrimLeft(m[2], "0")
	if minTrim == "" {
		minTrim = "0"
	}
	verOverflow := len(majTrim) > 9 || (m[2] != "" && len(minTrim) > 9)
	verInvalid := false
	isFuture := false
	majorNum := 0
	minorNum := 0
	if !verOverflow {
		major, err := strconv.Atoi(majTrim)
		if err != nil {
			verInvalid = true
			isFuture = true
		} else if major < 6 {
			return dppsFutureRawInfo{}
		} else {
			majorNum = major
			if m[2] != "" {
				minor, merr := strconv.Atoi(minTrim)
				if merr != nil {
					verInvalid = true
					isFuture = true
				} else {
					minorNum = minor
				}
			}
			if !verInvalid {
				isFuture = majorNum > 6 || (majorNum == 6 && minorNum >= 3)
			}
		}
	} else {
		verInvalid = true
		isFuture = true
	}
	if dppsIsMalformedFutureGPTVersion(canonical) {
		verInvalid = true
	}

	info := dppsFutureRawInfo{
		majorNum:         majorNum,
		minorNum:         minorNum,
		isGPT6Plus:       true,
		isFutureGPT6Plus: isFuture,
		invalid:          verInvalid,
	}
	if strings.HasPrefix(canonical, "gpt-image-") || strings.Contains(canonical, "gpt-image") || strings.Contains(canonical, "codex-auto") {
		info.invalid = true
	}

	ver := "gpt-" + m[1]
	if m[2] != "" {
		ver += "." + m[2]
	}
	tail := m[3]
	if tail == "" {
		info.base = ver
		info.ok = info.isFutureGPT6Plus && !info.invalid
		return info
	}

	// Scan the full token sequence across both '-' and '.' before suffix removal or dotted rejection
	// so embedded locked ("ultra"/"persistent"), disallowed ("none"/"minimal"), ambiguous families,
	// and dotted spellings (e.g. "gpt-6.3-astra.ultra", "gpt-6.2-nova.preview") are classified accurately.
	tokens := strings.FieldsFunc(strings.TrimLeft(tail, "-."), func(r rune) bool {
		return r == '-' || r == '.'
	})
	prevCodex := false
	for _, tok := range tokens {
		if prevCodex && tok == "auto" {
			info.invalid = true
		}
		prevCodex = tok == "codex"
		switch tok {
		case "ultra", "persistent":
			info.isLocked = true
			if info.lockedSuffix == "" {
				info.lockedSuffix = tok
			}
		case "none", "minimal":
			if tok == "none" {
				info.hasNone = true
			} else {
				info.hasMinimal = true
			}
			info.sawDisallowedEff = true
			if info.disallowedEff == "" {
				info.disallowedEff = tok
			}
		case "unknown":
			info.invalid = true
		case "luna", "terra":
			if info.family != "" && info.family != tok {
				info.ambiguousFamily = true
				info.invalid = true
			} else if info.family == "" {
				info.family = tok
			}
		case "sol", "astra":
			if tok == "astra" {
				info.hasAstra = true
			} else {
				info.hasSol = true
			}
			info.hasRestrictedFamily = true
			if info.family != "" && info.family != tok {
				info.ambiguousFamily = true
				info.invalid = true
			} else if info.family == "" {
				info.family = tok
			}
		}
	}

	// Dotted or otherwise non-hyphenated tails or trailing separators after a GPT-6+ version are always invalid aliases.
	strictMatch := dppsFutureGPTPattern.FindStringSubmatch(canonical)
	if strictMatch == nil || strings.Contains(tail, ".") || strings.HasSuffix(canonical, "-") || strings.HasSuffix(canonical, ".") || strings.HasSuffix(canonical, "_") {
		info.invalid = true
		info.ok = false
		return info
	}
	if !info.isFutureGPT6Plus {
		isKnownLegacy := IsGPT61SolModelSpelling(canonical) || IsGPT61TerraModelSpelling(canonical) || GPT62ModelID(canonical) != ""
		info.isKnownLegacy = isKnownLegacy
		disallowedRestricted := (info.hasNone && dppsRestrictedEffortDisallowed(info, canonical, "none")) ||
			(info.hasMinimal && dppsRestrictedEffortDisallowed(info, canonical, "minimal"))
		if disallowedRestricted {
			if isKnownLegacy {
				info.legacyRestrictedDisallowed = true
			} else {
				info.invalid = true
			}
		}
		info.ok = false
		return info
	}
	rest := strictMatch[3]

	for rest != "" {
		stripped := false
		for _, sfx := range dppsFutureLockedEffortSuffixes {
			if rest == sfx {
				rest = ""
				if info.rawSuffix == "" {
					info.rawSuffix = sfx
				}
				info.isLocked = true
				if info.lockedSuffix == "" {
					info.lockedSuffix = sfx
				}
				stripped = true
				break
			}
			if strings.HasSuffix(rest, "-"+sfx) {
				rest = strings.TrimSuffix(rest, "-"+sfx)
				if info.rawSuffix == "" {
					info.rawSuffix = sfx
				}
				info.isLocked = true
				if info.lockedSuffix == "" {
					info.lockedSuffix = sfx
				}
				stripped = true
				break
			}
		}
		if stripped {
			continue
		}
		for _, sfx := range dppsFutureEffortSuffixes {
			if sfx == "none" || sfx == "minimal" {
				if rest == sfx || strings.HasSuffix(rest, "-"+sfx) {
					info.sawDisallowedEff = true
					if info.disallowedEff == "" {
						info.disallowedEff = sfx
					}
				}
			}
			if rest == sfx {
				rest = ""
				if info.rawSuffix == "" {
					info.rawSuffix = sfx
				}
				if sfx != "openai-compact" && info.effortSuffix == "" {
					info.effortSuffix = sfx
				}
				stripped = true
				break
			}
			if strings.HasSuffix(rest, "-"+sfx) {
				rest = strings.TrimSuffix(rest, "-"+sfx)
				if info.rawSuffix == "" {
					info.rawSuffix = sfx
				}
				if sfx != "openai-compact" && info.effortSuffix == "" {
					info.effortSuffix = sfx
				}
				stripped = true
				break
			}
		}
		if stripped {
			continue
		}
		if dppsDateExactRE.MatchString(rest) {
			rest = ""
			stripped = true
			continue
		}
		if len(rest) > 11 && dppsDateSuffixRE.MatchString(rest[len(rest)-11:]) {
			rest = rest[:len(rest)-11]
			stripped = true
			continue
		}
		break
	}

	if rest == "" {
		info.base = ver
	} else {
		info.base = ver + "-" + rest
		info.family = firstNonEmpty(info.family, dppsKnownFamilyFromBase(info.base))
	}
	info.ok = !info.invalid && !info.isLocked && !(info.hasRestrictedFamily && info.sawDisallowedEff)
	return info
}

func dppsInspectFutureGPT6PlusRaw(model string) dppsFutureRawInfo {
	canonical := CanonicalizeOpenAIModelAliasSpelling(model)
	info := dppsInspectFutureGPT6PlusRawOnce(canonical)
	rawSlug := strings.ToLower(strings.TrimSpace(model))
	if slash := strings.LastIndexByte(rawSlug, '/'); slash >= 0 {
		rawSlug = strings.TrimSpace(rawSlug[slash+1:])
	}
	if locked := dppsRawGPTLockedToken(rawSlug); locked != "" {
		return dppsFutureRawInfo{isGPT6Plus: true, isFutureGPT6Plus: true, isLocked: true, lockedSuffix: locked, invalid: true}
	}
	if dppsIsMalformedFutureGPTVersion(rawSlug) || dppsIsMalformedFutureGPTVersion(canonical) {
		info.isGPT6Plus = true
		info.isFutureGPT6Plus = true
		info.invalid = true
		info.ok = false
	}
	if !info.isGPT6Plus && !info.isFutureGPT6Plus {
		return dppsFutureRawInfo{}
	}
	if info.isFutureGPT6Plus && info.ok {
		// Verify resulting base normalizes cleanly to itself with no remaining locked or modifier tokens.
		recheck := dppsInspectFutureGPT6PlusRawOnce(info.base)
		if !recheck.ok || recheck.invalid || recheck.isLocked || recheck.ambiguousFamily || recheck.base != info.base || recheck.rawSuffix != "" || recheck.sawDisallowedEff {
			info.ok = false
			info.rawSuffix = firstNonEmpty(info.rawSuffix, recheck.rawSuffix)
			if recheck.isLocked {
				info.isLocked = true
				info.lockedSuffix = firstNonEmpty(info.lockedSuffix, recheck.lockedSuffix)
			} else {
				info.invalid = true
			}
		}
	}
	return info
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// DppsFutureGPT6PlusBaseID normalizes sellable GPT-6.3+ and GPT-7+ OpenAI model IDs
// (including sellable effort/compact/date suffixes) to their base slug (e.g.
// "gpt-6.3-astra", or "gpt-7" for "gpt-7-high"). Models up through GPT-6.2 keep their
// existing upstream handlers untouched, and locked D-240 aliases ("-ultra",
// "-persistent") are refused (return "") so they cannot normalize silently.
func DppsFutureGPT6PlusBaseID(model string) string {
	info := dppsInspectFutureGPT6PlusRaw(model)
	if !info.isFutureGPT6Plus || !info.ok || info.isLocked || info.invalid {
		return ""
	}
	return info.base
}

// DppsFutureGPT6PlusSplitCompat returns the normalized base model and parsed
// reasoning effort suffix (excluding "openai-compact" and date qualifiers) for a
// valid GPT-6.3+ or GPT-7+ alias.
func DppsFutureGPT6PlusSplitCompat(model string) (baseModel, effort string, ok bool) {
	info := dppsInspectFutureGPT6PlusRaw(model)
	if !info.isFutureGPT6Plus || !info.ok || info.isLocked || info.invalid {
		return "", "", false
	}
	return info.base, info.effortSuffix, true
}

// DppsFutureGPT6PlusKnownFamily returns the approved GPT-6.3+ family
// ("luna", "terra", "sol", or "astra") when model belongs to GPT-6.3+ and
// carries that family token cleanly, or "" otherwise.
func DppsFutureGPT6PlusKnownFamily(model string) string {
	base := DppsFutureGPT6PlusBaseID(model)
	if base == "" {
		return ""
	}
	return dppsKnownFamilyFromBase(base)
}

// DppsIsFutureGPT6PlusModel reports whether model belongs to GPT-6.3+ or GPT-7+.
func DppsIsFutureGPT6PlusModel(model string) bool {
	return DppsFutureGPT6PlusBaseID(model) != ""
}

// DppsFutureGPT6PlusBaseInstructions picks the closest bundled Codex base
// prompt for GPT-6.3+ and later generations.
func DppsFutureGPT6PlusBaseInstructions(model string) string {
	base := DppsFutureGPT6PlusBaseID(model)
	if base == "" {
		return ""
	}
	if DppsFutureGPT6PlusKnownFamily(base) == "astra" {
		return codexInstructionsTemplate(CodexGPT62AstraMetadata)
	}
	return codexInstructionsTemplate(CodexGPT62SolMetadata)
}

func dppsLockedEffortErr(eff string) error {
	if strings.EqualFold(strings.TrimSpace(eff), "persistent") {
		return errors.New(`model does not support reasoning effort "persistent"`)
	}
	return errors.New(`model does not support reasoning effort "ultra"`)
}

func dppsRestrictedEffortErr(eff string) error {
	if strings.EqualFold(strings.TrimSpace(eff), "minimal") {
		return errors.New(`model does not support reasoning effort "minimal"; use low, medium, high, xhigh or max`)
	}
	return errors.New(`model does not support reasoning effort "none"; use low, medium, high, xhigh or max`)
}

func dppsCheckKnownLegacyEffort(model, eff string) error {
	if eff == "" {
		return nil
	}
	if ValidateGPT62ReasoningEffort(model, eff) != nil ||
		ValidateGPT61SolReasoningEffort(model, eff) != nil ||
		ValidateGPT61TerraReasoningEffort(model, eff) != nil {
		return dppsRestrictedEffortErr(eff)
	}
	return nil
}

// DppsValidateFutureGPT6PlusReasoningEffort enforces published reasoning rules
// for GPT-6+ models, including D-240 (ultra/persistent always locked across 6.0+)
// and malformed-alias guards before legacy dispatch, plus none/minimal rules for 6.3+/7+.
func DppsValidateFutureGPT6PlusReasoningEffort(model, effort string) error {
	eff := strings.ToLower(strings.TrimSpace(effort))
	switch eff {
	case "ultra", "persistent":
		return dppsLockedEffortErr(eff)
	}
	info := dppsInspectFutureGPT6PlusRaw(model)
	if !info.isGPT6Plus && !info.isFutureGPT6Plus {
		return nil
	}
	if info.isLocked {
		return dppsLockedEffortErr(firstNonEmpty(info.lockedSuffix, info.rawSuffix, "ultra"))
	}
	if info.ambiguousFamily {
		return errors.New("model has ambiguous model family")
	}
	if info.invalid {
		return errors.New("model alias is not supported")
	}
	canonical := CanonicalizeOpenAIModelAliasSpelling(model)
	if !info.isFutureGPT6Plus {
		if dppsRestrictedEffortDisallowed(info, canonical, eff) {
			if info.isKnownLegacy {
				if err := ValidateGPT62ReasoningEffort(model, eff); err != nil {
					return err
				}
				if err := ValidateGPT61SolReasoningEffort(model, eff); err != nil {
					return err
				}
				if err := ValidateGPT61TerraReasoningEffort(model, eff); err != nil {
					return err
				}
			}
			return dppsRestrictedEffortErr(eff)
		}
		return nil
	}
	if dppsRestrictedEffortDisallowed(info, canonical, eff) {
		return dppsRestrictedEffortErr(eff)
	}
	if info.sawDisallowedEff {
		badEff := firstNonEmpty(info.disallowedEff, info.effortSuffix, info.rawSuffix, "none")
		if dppsRestrictedEffortDisallowed(info, canonical, badEff) {
			return dppsRestrictedEffortErr(badEff)
		}
	}
	return nil
}

// DppsValidateFutureGPT6PlusRawEffort validates both requested (raw suffix) and
// resolved model names plus every supplied reasoning effort field before normalization.
func DppsValidateFutureGPT6PlusRawEffort(requestedModel, resolvedModel string, efforts ...string) error {
	if err := DppsValidateFutureGPT6PlusReasoningEffort(requestedModel, ""); err != nil {
		return err
	}
	if err := DppsValidateFutureGPT6PlusReasoningEffort(resolvedModel, ""); err != nil {
		return err
	}
	reqInfo := dppsInspectFutureGPT6PlusRaw(requestedModel)
	resInfo := dppsInspectFutureGPT6PlusRaw(resolvedModel)
	deferToLegacy := resInfo.isKnownLegacy && reqInfo.isKnownLegacy && reqInfo.majorNum == resInfo.majorNum && reqInfo.minorNum == resInfo.minorNum && reqInfo.family == resInfo.family
	if resInfo.legacyRestrictedDisallowed {
		return dppsRestrictedEffortErr(firstNonEmpty(resInfo.disallowedEff, "none"))
	}
	if reqInfo.legacyRestrictedDisallowed && !deferToLegacy {
		return dppsRestrictedEffortErr(firstNonEmpty(reqInfo.disallowedEff, "none"))
	}
	if reqInfo.isKnownLegacy && !deferToLegacy {
		canonicalReq := CanonicalizeOpenAIModelAliasSpelling(requestedModel)
		for _, sfx := range []string{"minimal", "none"} {
			if strings.HasSuffix(canonicalReq, "-"+sfx) {
				if err := dppsCheckKnownLegacyEffort(requestedModel, sfx); err != nil {
					return err
				}
			}
		}
	}
	for _, eff := range efforts {
		if strings.TrimSpace(eff) == "" {
			continue
		}
		if !(reqInfo.isKnownLegacy && deferToLegacy) {
			if err := DppsValidateFutureGPT6PlusReasoningEffort(requestedModel, eff); err != nil {
				return err
			}
		}
		if err := DppsValidateFutureGPT6PlusReasoningEffort(resolvedModel, eff); err != nil {
			return err
		}
		if reqInfo.isKnownLegacy && !deferToLegacy {
			if err := dppsCheckKnownLegacyEffort(requestedModel, strings.ToLower(strings.TrimSpace(eff))); err != nil {
				return err
			}
		}
	}
	return nil
}
