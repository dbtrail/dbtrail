package consoleapp

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
)

// The check asks for the lock the copy of an RDS source takes: what an
// operator chose, and lock-all when nobody chose.
func TestFullReadLockOf(t *testing.T) {
	mode, set, err0 := upConsoleBaselineLockMode, upConsoleBaselineLockModeSet, upConsoleBaselineLockModeErr
	defer func() {
		upConsoleBaselineLockMode, upConsoleBaselineLockModeSet, upConsoleBaselineLockModeErr = mode, set, err0
	}()
	for _, c := range []struct {
		name    string
		env     baseline.LockMode // "" = not set
		envErr  error
		saved   string
		grants  string // "" = SHOW GRANTS is not read
		want    string
		missing []string
		wantErr string
	}{
		{name: "nothing chosen, missing", grants: "GRANT SELECT ON `shop`.* TO `d`@`%`", want: "lock-all", missing: []string{"shop"}},
		{name: "nothing chosen, RELOAD and BACKUP_ADMIN do not help there", grants: "GRANT RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO `d`@`%`", want: "lock-all", missing: []string{"shop"}},
		{name: "nothing chosen, granted", grants: "GRANT SELECT, LOCK TABLES ON `shop`.* TO `d`@`%`", want: "lock-all"},
		{name: "chosen at startup", env: baseline.LockModeFTWRL, want: "ftwrl"},
		{name: "chosen no lock", env: baseline.LockModeNoLock, want: "no-lock"},
		{name: "saved wins over startup", env: baseline.LockModeFTWRL, saved: "safe-no-lock", want: "safe-no-lock"},
		{name: "a startup value nobody can read", envErr: errors.New("unknown lock mode"), wantErr: "unknown lock mode"},
	} {
		t.Run(c.name, func(t *testing.T) {
			upConsoleBaselineLockMode, upConsoleBaselineLockModeSet, upConsoleBaselineLockModeErr = baseline.DefaultLockMode, c.env != "", c.envErr
			if c.env != "" {
				upConsoleBaselineLockMode = c.env
			}
			reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
			if err != nil {
				t.Fatal(err)
			}
			if c.saved != "" {
				if err := reg.SetBackupSetting(console.BackupSettingLockMode, &c.saved); err != nil {
					t.Fatal(err)
				}
			}
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if c.grants != "" {
				mock.ExpectQuery("SHOW GRANTS").WillReturnRows(sqlmock.NewRows([]string{"g"}).AddRow(c.grants))
			}
			got, err := fullReadLockOf(reg)(context.Background(), db, []string{"shop"})
			if c.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("err = %v", err)
				}
				return
			}
			if err != nil || got.Mode != c.want || !reflect.DeepEqual(got.Missing, c.missing) {
				t.Errorf("got %+v %v", got, err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Error(err)
			}
		})
	}
}
