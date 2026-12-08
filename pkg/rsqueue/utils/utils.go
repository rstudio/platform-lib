package utils

// Copyright (C) 2022 by RStudio, PBC

import (
	"regexp"
)

var lockError = regexp.MustCompile("database .*is locked[^\n]*")

// IsSqliteLockError checks to see if an error is a SQLite3 database locked error
func IsSqliteLockError(err error) bool {
	if err == nil {
		return false
	}
	return lockError.MatchString(err.Error())
}
