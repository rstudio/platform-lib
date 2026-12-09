package test

// Copyright (C) 2022 by RStudio, PBC

import (
	"io/ioutil"
	"os"
)

// TempDirHelper helps tests create and destroy temporary directories.
type TempDirHelper struct {
	prefix string
	dir    string
}

// NewTempDirHelper creates a helper that can create and destroy temporary
// directories.
func NewTempDirHelper() TempDirHelper {
	return TempDirHelper{
		prefix: "rstudio-queue-test-",
	}
}

// SetUp creates a temporary directory
func (h *TempDirHelper) SetUp() error {
	var err error
	h.dir, err = ioutil.TempDir("", h.prefix)
	return err
}

// TearDown removes the configured directory
func (h *TempDirHelper) TearDown() error {
	var err error
	if h.dir != "" {
		err = os.RemoveAll(h.dir)
		h.dir = ""
	}
	return err
}

// Dir returns the path to the configured directory
func (h *TempDirHelper) Dir() string {
	return h.dir
}
