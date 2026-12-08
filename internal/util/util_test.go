package util

// Copyright (C) 2022 by RStudio, PBC.

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

// PackageSuite has no tests. It wires this package into the test run, as
// scripts/test-wiring.sh requires.
type PackageSuite struct {
	suite.Suite
}

func TestPackageSuite(t *testing.T) {
	suite.Run(t, &PackageSuite{})
}
