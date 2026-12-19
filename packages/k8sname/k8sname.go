// Package k8sname names a deployment's Kubernetes objects. It is separate from
// packages/k8s so services that only need the name — the control plane, to find a
// deployment's logs — do not link the Kubernetes client.
package k8sname

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strings"
)

var dns1123 = regexp.MustCompile(`[^a-z0-9-]+`)

// ObjectName is the name of a deployment's Kubernetes objects:
// nebula-<org-slug>-<deployment-name>, within the 63-character DNS label limit. A
// name that would be longer is truncated and suffixed with a hash of the full name,
// so two long names that share a prefix never collide.
func ObjectName(orgSlug, deploymentName string) string {
	full := dns1123.ReplaceAllString(strings.ToLower("nebula-"+orgSlug+"-"+deploymentName), "-")
	full = strings.Trim(full, "-")
	if len(full) <= 63 {
		return full
	}
	sum := sha256.Sum256([]byte(full))
	return strings.TrimRight(full[:54], "-") + "-" + hex.EncodeToString(sum[:])[:8]
}
