//go:build integration

package adoption_test

import (
	"fmt"
	"testing"

	"example.com/backend/tests/fixtures/probe"
)

func TestPostgresDNS(t *testing.T) {
	l := newLab(t)
	write(t, l.checkout+"/deploy/postgres.sql", read(t, l.root+"/deploy/postgres.sql"))
	l.compile(t, l.root, l.scratch+"/case", "test", "-c", "-tags=integration", "./tests/integration/testdata/probe")
	l.secrets(t, "notes", composition{Postgres: true})
	l.startPostgres(t, "notes")
	l.psql(t, "postgres", "GRANT CONNECT ON DATABASE notes TO notes_app;")
	write(t, l.scratch+"/hosts", []byte("127.0.0.1 postgres.test other.test\n"))
	roles := []string{"notes_app", "notes_migrator"}
	checkRoles := func() {
		t.Helper()
		for _, role := range roles {
			id := l.start(t, "65532:65532", "/case", []string{
				"--mount", bind(l.scratch+"/case", "/case"),
				"--mount", bind(l.scratch+"/"+role, "/run/login"),
				"--mount", bind(l.scratch+"/hosts", "/etc/hosts"),
				"-e", "LOGIN=" + role,
			}, l.runtime, "-test.v", "-test.timeout=15s", "-test.run=^TestDNSLogin$")
			result(t, id, "TestDNSLogin")
		}
	}
	for _, role := range roles {
		write(t, l.scratch+"/"+role+"/wrong.crt", read(t, l.scratch+"/probe/other.crt"))
		write(t, l.scratch+"/"+role+"/wrong.password", probe.Password())
	}
	checkRoles()

	for _, role := range roles {
		dir := l.scratch + "/" + role
		write(t, dir+"/wrong.crt", read(t, dir+"/ca.crt"))
		write(t, dir+"/wrong.password", read(t, dir+"/password"))
		password := probe.Password()
		l.psql(t, "postgres", fmt.Sprintf("ALTER ROLE %s PASSWORD '%s';", role, password))
		write(t, dir+"/password", password)
	}
	check(t, probe.StopPostgres(l.pg))
	ca := probe.IssueTLS(t, l.scratch, "postgres")
	for _, role := range roles {
		write(t, l.scratch+"/"+role+"/ca.crt", ca)
	}
	docker(t, "start", l.pg)
	probe.WaitPostgres(t, l.pg)
	checkRoles()
	check(t, probe.StopPostgres(l.pg))
}
