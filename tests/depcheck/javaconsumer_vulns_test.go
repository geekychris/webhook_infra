package depcheck

import (
	"fmt"
	"path/filepath"
	"testing"
)

// TestJavaConsumerTransitiveDepsNotVulnerable resolves the effective versions
// of tomcat-embed-core, jackson-bom (jackson-core/jackson-databind 3.x) and
// vaadin flow-server for clients/java-consumer/pom.xml and fails if any is
// below the version that fixes the advisories reported in CONDUIT-3.
// A property set in the module pom overrides the one managed by
// spring-boot-dependencies.
func TestJavaConsumerTransitiveDepsNotVulnerable(t *testing.T) {
	pom, err := loadPOM(filepath.Join("..", "..", "clients", "java-consumer", "pom.xml"))
	if err != nil {
		t.Fatalf("loading pom: %v", err)
	}
	bomURL := fmt.Sprintf(
		"https://repo1.maven.org/maven2/org/springframework/boot/spring-boot-dependencies/%s/spring-boot-dependencies-%s.pom",
		pom.Parent.Version, pom.Parent.Version)
	var bom *mavenPOM
	resolve := func(prop string) string {
		if v, ok := pom.Properties[prop]; ok {
			return v
		}
		if bom == nil {
			if bom, err = fetchPOM(bomURL); err != nil {
				t.Fatalf("fetching %s: %v", bomURL, err)
			}
		}
		return bom.Properties[prop]
	}

	checks := []struct{ name, prop, fixed, advisories string }{
		{"org.apache.tomcat.embed:tomcat-embed-core", "tomcat.version", "11.0.25", "GHSA-f525-44xv-f2qj, GHSA-9xv2-5v5q-p794, GHSA-h3x4-894j-xpx5, GHSA-gcx9-497g-6cp6"},
		{"tools.jackson.core:jackson-databind / jackson-core", "jackson-bom.version", "3.1.7", "GHSA-wv8q-qhhj-9h54, GHSA-cxp5-3px4-pw24, GHSA-7hhh-6rmp-j9qf, GHSA-p6pp-m3f8-5c89 and others"},
		{"com.vaadin:flow-server", "vaadin.version", "25.0.2", "GHSA-rjgh-wgc7-m37j"},
	}
	for _, c := range checks {
		got := resolve(c.prop)
		if got == "" || compareVersions(got, c.fixed) < 0 {
			t.Errorf("%s resolves to %q via %s, need >= %s (%s)", c.name, got, c.prop, c.fixed, c.advisories)
		}
	}
}
