// Package depcheck verifies that dependency versions declared in non-Go
// manifests (which the Go toolchain never resolves or builds) are not known
// to be vulnerable. There is no Java/Maven toolchain in this environment, so
// the effective version of transitive dependencies is resolved by reading
// the relevant Maven BOM poms directly.
//
// Run:
//
//	go test ./tests/depcheck/... -run TestJavaConsumerSpringWebmvcNotVulnerable -v
package depcheck

import (
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// mavenProperties captures a Maven POM's arbitrary <properties> children as a map.
type mavenProperties map[string]string

func (p *mavenProperties) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	*p = map[string]string{}
	for {
		tok, err := d.Token()
		if err != nil {
			return err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			var val string
			if err := d.DecodeElement(&val, &t); err != nil {
				return err
			}
			(*p)[t.Name.Local] = val
		case xml.EndElement:
			if t.Name == start.Name {
				return nil
			}
		}
	}
}

type mavenDependency struct {
	GroupID    string `xml:"groupId"`
	ArtifactID string `xml:"artifactId"`
	Version    string `xml:"version"`
}

type mavenPOM struct {
	XMLName xml.Name `xml:"project"`
	Parent  struct {
		GroupID    string `xml:"groupId"`
		ArtifactID string `xml:"artifactId"`
		Version    string `xml:"version"`
	} `xml:"parent"`
	DependencyManagement struct {
		Dependencies struct {
			Dependency []mavenDependency `xml:"dependency"`
		} `xml:"dependencies"`
	} `xml:"dependencyManagement"`
	Properties mavenProperties `xml:"properties"`
}

func loadPOM(path string) (*mavenPOM, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var pom mavenPOM
	if err := xml.Unmarshal(data, &pom); err != nil {
		return nil, fmt.Errorf("parsing %s: %w", path, err)
	}
	return &pom, nil
}

func fetchPOM(url string) (*mavenPOM, error) {
	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: unexpected status %s", url, resp.Status)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var pom mavenPOM
	if err := xml.Unmarshal(body, &pom); err != nil {
		return nil, fmt.Errorf("parsing %s: %w", url, err)
	}
	return &pom, nil
}

// compareVersions compares dotted numeric version strings (e.g. "6.2.19" vs
// "7.0.9"). It returns <0, 0 or >0 as a < b, a == b or a > b. Non-numeric
// trailing qualifiers (e.g. ".RELEASE") are ignored for the segments they
// appear in.
func compareVersions(a, b string) int {
	as := strings.Split(a, ".")
	bs := strings.Split(b, ".")
	for i := 0; i < len(as) || i < len(bs); i++ {
		var av, bv int
		if i < len(as) {
			av, _ = strconv.Atoi(strings.TrimRightFunc(as[i], func(r rune) bool { return r < '0' || r > '9' }))
		}
		if i < len(bs) {
			bv, _ = strconv.Atoi(strings.TrimRightFunc(bs[i], func(r rune) bool { return r < '0' || r > '9' }))
		}
		if av != bv {
			return av - bv
		}
	}
	return 0
}

// TestJavaConsumerSpringWebmvcNotVulnerable resolves the effective
// org.springframework:spring-webmvc version used by
// clients/java-consumer/pom.xml and fails if it is older than the version
// that fixes GHSA-j9f9-w8pj-32f8 (SSE stream corruption rendering fragments)
// and GHSA-pc63-qcmh-9cmg (improper path limitation in XsltView): both are
// fixed starting with Spring Framework 7.0.9, there is no fix on the 6.2.x
// line.
func TestJavaConsumerSpringWebmvcNotVulnerable(t *testing.T) {
	const fixedVersion = "7.0.9"

	pomPath := filepath.Join("..", "..", "clients", "java-consumer", "pom.xml")
	pom, err := loadPOM(pomPath)
	if err != nil {
		t.Fatalf("loading %s: %v", pomPath, err)
	}

	// An explicit override would take precedence over whatever the parent BOM manages.
	for _, dep := range pom.DependencyManagement.Dependencies.Dependency {
		if dep.GroupID == "org.springframework" && dep.ArtifactID == "spring-webmvc" {
			if compareVersions(dep.Version, fixedVersion) < 0 {
				t.Fatalf("clients/java-consumer/pom.xml pins org.springframework:spring-webmvc %s directly, which is vulnerable to GHSA-j9f9-w8pj-32f8 and GHSA-pc63-qcmh-9cmg (fixed in %s)", dep.Version, fixedVersion)
			}
			return
		}
	}
	if v, ok := pom.Properties["spring-framework.version"]; ok {
		if compareVersions(v, fixedVersion) < 0 {
			t.Fatalf("clients/java-consumer/pom.xml sets spring-framework.version=%s, which is vulnerable to GHSA-j9f9-w8pj-32f8 and GHSA-pc63-qcmh-9cmg (fixed in %s)", v, fixedVersion)
		}
		return
	}

	if pom.Parent.ArtifactID != "spring-boot-starter-parent" {
		t.Fatalf("clients/java-consumer/pom.xml parent is %s, not spring-boot-starter-parent; update this test's resolution logic", pom.Parent.ArtifactID)
	}

	// spring-boot-starter-parent inherits dependencyManagement (including
	// spring-framework.version) from spring-boot-dependencies at the same version.
	bomURL := fmt.Sprintf(
		"https://repo1.maven.org/maven2/org/springframework/boot/spring-boot-dependencies/%s/spring-boot-dependencies-%s.pom",
		pom.Parent.Version, pom.Parent.Version,
	)
	bom, err := fetchPOM(bomURL)
	if err != nil {
		t.Fatalf("resolving spring-framework version managed by spring-boot-starter-parent %s: %v", pom.Parent.Version, err)
	}
	resolved, ok := bom.Properties["spring-framework.version"]
	if !ok {
		t.Fatalf("spring-boot-dependencies %s does not declare a spring-framework.version property; update this test's resolution logic", pom.Parent.Version)
	}

	if compareVersions(resolved, fixedVersion) < 0 {
		t.Fatalf(
			"clients/java-consumer depends on org.springframework:spring-webmvc %s (managed by spring-boot-starter-parent %s), which is vulnerable to GHSA-j9f9-w8pj-32f8 and GHSA-pc63-qcmh-9cmg; fixed in Spring Framework %s (requires upgrading spring-boot-starter-parent)",
			resolved, pom.Parent.Version, fixedVersion,
		)
	}
}
